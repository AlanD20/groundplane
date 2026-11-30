package gitpreview

import (
	"context"
	"slices"
	"strings"
	"testing"

	policy "github.com/AlanD20/groundplane/internal/common/gitpreviewpolicy"
	"github.com/AlanD20/groundplane/internal/controller/gitdelivery"
	policyrecord "github.com/AlanD20/groundplane/internal/infra/etcd/gitpreviewpolicy"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"github.com/AlanD20/groundplane/internal/infra/githubapp"
	"github.com/AlanD20/groundplane/pkg/errs"
)

// TASK-147. Policy edits while GitHub is in flight must reject the write and
// leave its exact wake pending. A verified exclusion is still acknowledged.
func TestWakeRequiresCurrentDurableObservation(t *testing.T) {
	worker, fixture, identity := newWorkerFixture(t)
	wake := fixture.wake(identity)
	fixture.live.HeadRepositoryID++
	if err := worker.processWake(t.Context(), wake); err != nil {
		t.Fatal(err)
	}
	basis := readPreview(t, worker.repository, identity)
	if basis.observationRevision <= 0 || basis.stateRevision != 0 || fixture.acks != 1 {
		t.Fatal("authenticated fork exclusion claimed quota or was acknowledged without a durable observation")
	}
	fixture.live.HeadRepositoryID = identity.RepositoryID
	fixture.afterObserve = func() { fixture.guard = fixture.store.evidence(fixture.guard.Key) }
	err := worker.processWake(t.Context(), wake)
	requireKind(t, err, errs.KindStateConflict)
	if fixture.acks != 1 ||
		readPreview(t, worker.repository, identity).observationRevision != basis.observationRevision {
		t.Fatal("policy edit during provider observation acknowledged or changed the preview")
	}
	fixture.afterObserve = nil
	if err := worker.processWake(t.Context(), wake); err != nil {
		t.Fatal(err)
	}
	phase(t, readPreview(t, worker.repository, identity), PhaseOpen, 1, 1)
	if fixture.acks != 2 {
		t.Fatal("fresh verified source was not acknowledged")
	}
}

// RUN-09. Durable owned discovery remains possible after policy deletion and
// only terminal retirement unlinks it. Provider unavailability proves no close.
func TestDiscoveryAndRetirementUseSeparateAuthority(t *testing.T) {
	worker, fixture, identity := newWorkerFixture(t)
	if err := worker.pollDiscovery(t.Context()); err != nil {
		t.Fatal(err)
	}
	if fixture.discovered != 1 || fixture.observed != 1 {
		t.Fatal("a list candidate was not re-read exactly")
	}
	phase(t, readPreview(t, worker.repository, identity), PhaseOpen, 1, 1)
	fixture.providerError = errs.New(errs.KindRequestUnavailable, "provider unavailable")
	if err := worker.pollOwned(t.Context()); err == nil {
		t.Fatal("unavailable provider reported successful observation")
	}
	phase(t, readPreview(t, worker.repository, identity), PhaseOpen, 1, 1)
	if len(fixture.advanced) != 0 {
		t.Fatal("worker advanced native work through a failed provider recheck")
	}
	fixture.policyRemoved = true
	if err := worker.pollOwned(t.Context()); err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(fixture.advanced, []Phase{PhaseClosing}) || fixture.observed != 2 {
		t.Fatal("policy removal required credentials or did not advance owned cleanup")
	}
	ids, _, err := worker.repository.ListOwned(t.Context(), "", 4)
	if err != nil || !slices.Equal(ids, []Identity{identity}) {
		t.Fatalf("closing preview lost its discovery claim: %v, %v", ids, err)
	}
	current := readPreview(t, worker.repository, identity)
	guards := []keyvalue.Condition{fixture.store.evidence("/native/clean")}
	if _, err := worker.repository.CompleteCleanup(t.Context(), current, guards, workqueue.Change{}); err != nil {
		t.Fatal(err)
	}
	ids, _, err = worker.repository.ListOwned(t.Context(), "", 4)
	if err != nil || len(ids) != 0 {
		t.Fatalf("retired preview remained in the work inventory: %v, %v", ids, err)
	}
}

// TASK-147. An exact closed lookup without head metadata withdraws the owned
// generation; GitHub errors and payload hints alone cannot close it.
func TestExactHeadlessCloseRequiresLiveProvider(t *testing.T) {
	worker, fixture, identity := newWorkerFixture(t)
	wake := fixture.wake(identity)
	if err := worker.processWake(t.Context(), wake); err != nil {
		t.Fatal(err)
	}
	fixture.live = githubapp.PullRequest{
		Number:           identity.Number,
		BaseRepositoryID: identity.RepositoryID,
		State:            "closed",
	}
	fixture.providerError = errs.New(errs.KindScopeUnauthorized, "provider authorization changed")
	err := worker.processWake(t.Context(), wake)
	requireKind(t, err, errs.KindScopeUnauthorized)
	phase(t, readPreview(t, worker.repository, identity), PhaseOpen, 1, 1)
	fixture.providerError = nil
	if err := worker.processWake(t.Context(), wake); err != nil {
		t.Fatal(err)
	}
	phase(t, readPreview(t, worker.repository, identity), PhaseClosing, 1, 1)
	if fixture.acks != 2 {
		t.Fatal("exact close and error were acknowledged incorrectly")
	}
}

func TestTrialAdmissionRejectsPreviewWrites(t *testing.T) {
	worker, fixture, identity := newWorkerFixture(t)
	wake := fixture.wake(identity)
	fixture.afterObserve = func() { fixture.mutationBlocked = true }
	err := worker.processWake(t.Context(), wake)
	requireKind(t, err, errs.KindResourceInUse)
	basis := readPreview(t, worker.repository, identity)
	if basis.observationRevision != 0 || fixture.acks != 0 {
		t.Fatal("unqualified Controller wrote or acknowledged a preview observation")
	}
	_, err = worker.AdmitWake(t.Context(), wake.Wake)
	requireKind(t, err, errs.KindResourceInUse)
}

type workerFixture struct {
	mutationBlocked            bool
	store                      *memoryStore
	repo                       *Repository
	snapshot                   policyrecord.Snapshot
	guard                      keyvalue.Condition
	index                      keyvalue.Condition
	policyRemoved              bool
	live                       githubapp.PullRequest
	afterObserve               func()
	providerError              error
	observed, discovered, acks int
	advanced                   []Phase
}

func newWorkerFixture(t *testing.T) (*Worker, *workerFixture, Identity) {
	t.Helper()
	store := newMemoryStore()
	repo := &Repository{store: store}
	identity := previewIdentity()
	guard := store.evidence("/test/policy")
	index := store.evidence("/test/index")
	source := stateSource(State{Identity: identity, ConnectionGeneration: 1})
	fixture := &workerFixture{store: store, repo: repo, guard: guard, index: index,
		snapshot: policyrecord.Snapshot{Revision: guard.ModRevision,
			Policy: policy.Policy{
				TenantID:  identity.TenantID,
				ProjectID: identity.ProjectID,
				Source:    source,
				Quota:     2,
				BaseRef:   "main",
			}},
		live: githubapp.PullRequest{Number: identity.Number, BaseRepositoryID: identity.RepositoryID,
			HeadRepositoryID: identity.RepositoryID, HeadSHA: strings.Repeat("a", 40), State: "open", BaseRef: "main"},
	}
	return &Worker{
		repository: repo,
		policies:   fixture,
		wakes:      fixture,
		provider:   fixture,
		lifecycle:  fixture,
		admission:  fixture,
	}, fixture, identity
}

func (fixture *workerFixture) CheckMutation(context.Context, string) error {
	if fixture.mutationBlocked {
		return errs.New(errs.KindResourceInUse, "test Controller recovery trial")
	}
	return nil
}

func (fixture *workerFixture) Lookup(context.Context, string, int64) (policyrecord.Snapshot, error) {
	if fixture.policyRemoved {
		return policyrecord.Snapshot{Policy: policy.Policy{ProjectID: fixture.snapshot.Policy.ProjectID}}, nil
	}
	snapshot := fixture.snapshot
	snapshot.Revision = fixture.guard.ModRevision
	return snapshot, nil
}

func (fixture *workerFixture) Find(
	ctx context.Context,
	source policy.Source,
	_ int64,
) (policyrecord.SourceIndex, error) {
	if fixture.policyRemoved || source != fixture.snapshot.Policy.Source {
		return policyrecord.SourceIndex{Condition: fixture.index}, nil
	}
	current, err := fixture.Lookup(ctx, fixture.snapshot.Policy.ProjectID, 0)
	return policyrecord.SourceIndex{Policies: []policyrecord.Snapshot{current}, Condition: fixture.index}, err
}

func (fixture *workerFixture) Conditions(context.Context, policyrecord.Snapshot) ([]keyvalue.Condition, error) {
	return []keyvalue.Condition{fixture.guard}, nil
}

func (fixture *workerFixture) RetirementConditions(
	context.Context,
	policyrecord.Snapshot,
	string,
	policy.Source,
) ([]keyvalue.Condition, error) {
	if fixture.policyRemoved {
		return []keyvalue.Condition{fixture.guard}, nil
	}
	return nil, nil
}

func (fixture *workerFixture) ListProjects(context.Context, string, int64) ([]string, string, error) {
	return []string{fixture.snapshot.Policy.ProjectID}, "", nil
}

func (fixture *workerFixture) Observe(context.Context, policy.Source, int64) (githubapp.PullRequest, error) {
	fixture.observed++
	if fixture.afterObserve != nil {
		fixture.afterObserve()
	}
	return fixture.live, fixture.providerError
}

func (fixture *workerFixture) Discover(context.Context, policy.Source, string, int) ([]int64, bool, error) {
	fixture.discovered++
	return []int64{fixture.live.Number}, false, nil
}

func (fixture *workerFixture) PendingPullRequestWakes(
	context.Context,
	string,
) ([]gitdelivery.PullRequestWakeReceipt, string, error) {
	return nil, "", nil
}

func (fixture *workerFixture) CompletePullRequestWakeFenced(
	ctx context.Context,
	_ gitdelivery.PullRequestWakeReceipt,
	guards []keyvalue.Condition,
) error {
	result, err := fixture.store.Transact(ctx, guards, nil)
	if err != nil {
		return err
	}
	if !result.Succeeded {
		return stateConflict()
	}
	fixture.acks++
	return nil
}

func (fixture *workerFixture) Advance(ctx context.Context, identity Identity) (Progress, error) {
	basis, err := fixture.repo.Read(ctx, identity)
	if err != nil {
		return Progress{}, err
	}
	fixture.advanced = append(fixture.advanced, basis.state.Phase)
	return Progress{}, nil
}

func (fixture *workerFixture) wake(identity Identity) gitdelivery.PullRequestWakeReceipt {
	source := fixture.snapshot.Policy.Source
	return gitdelivery.PullRequestWakeReceipt{
		Wake: gitdelivery.PullRequestWake{Number: identity.Number, Source: gitdelivery.PullRequestWakeSource{
			ConnectionID: source.ConnectionID, ConnectionScopeKind: source.ScopeKind, ConnectionScopeID: source.ScopeID,
			ConnectionGeneration: int64(
				source.Generation,
			), InstallationID: source.InstallationID, RepositoryID: source.RepositoryID,
		}},
	}
}
