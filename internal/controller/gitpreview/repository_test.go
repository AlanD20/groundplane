package gitpreview

import (
	"bytes"
	"context"
	"sort"
	"strings"
	"sync"
	"testing"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/infra/etcd/githubconnection"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"github.com/AlanD20/groundplane/pkg/errs"
)

// RUN-02 and RUN-09 exercise the analogous ownership boundary. Competing
// previews cannot acquire a second claim or rely on cleanup that failed.
func TestConcurrentAdmissionAndCleanupRetainExactClaim(t *testing.T) {
	ctx := t.Context()
	store := newMemoryStore()
	store.quotaReads = make(chan struct{}, 2)
	store.resume = make(chan struct{})
	repo := &Repository{store: store}
	first := previewIdentity()
	second := first
	second.Number++
	firstRead := readPreview(t, repo, first)
	secondRead := readPreview(t, repo, second)
	admission := testAdmission(store)
	type outcome struct {
		snapshot Snapshot
		err      error
	}
	results := make(chan outcome, 2)
	for _, basis := range []Snapshot{firstRead, secondRead} {
		go func() {
			snapshot, err := repo.Observe(ctx, basis, observed(basis.identity, "a", true), admission)
			results <- outcome{snapshot, err}
		}()
	}
	<-store.quotaReads
	<-store.quotaReads
	close(store.resume)
	resultA, resultB := <-results, <-results
	store.quotaReads = nil
	if resultA.err != nil {
		resultA, resultB = resultB, resultA
	}
	if resultA.err != nil {
		t.Fatal(resultA.err)
	}
	requireKind(t, resultB.err, errs.KindStateConflict)
	winning := resultA.snapshot.identity
	losing := second
	if winning == second {
		losing = first
	}
	phase(t, resultA.snapshot, PhaseOpen, 1, 1)
	if _, exists := readPreview(t, repo, losing).State(); exists {
		t.Fatal("losing transaction left a preview behind")
	}
	closing, err := repo.Observe(ctx, resultA.snapshot, observed(winning, "a", false), admission)
	if err != nil {
		t.Fatal(err)
	}
	phase(t, closing, PhaseClosing, 1, 1)
	failed, err := repo.FailCleanup(ctx, closing, []keyvalue.Condition{store.evidence("/native/failure")}, "")
	if err != nil {
		t.Fatal(err)
	}
	phase(t, failed, PhaseCleanupFailed, 1, 1)
	_, err = repo.Observe(ctx, readPreview(t, repo, losing), observed(losing, "a", true), admission)
	requireKind(t, err, errs.KindResourceInUse)
	proof := []keyvalue.Condition{store.evidence("/native/complete")}
	_, err = repo.CompleteCleanup(ctx, closing, proof, workqueue.Change{})
	requireKind(t, err, errs.KindStateConflict)
	retry, err := repo.retryCleanup(ctx, failed, []keyvalue.Condition{store.evidence("/native/retry")})
	if err != nil {
		t.Fatal(err)
	}
	_, err = repo.CompleteCleanup(ctx, retry, proof, workqueue.Change{})
	if err != nil {
		t.Fatal(err)
	}
	acquired, err := repo.Observe(ctx, readPreview(t, repo, losing), observed(losing, "a", true), admission)
	if err != nil {
		t.Fatal(err)
	}
	phase(t, acquired, PhaseOpen, 1, 1)
}

// TASK-147 exercises the analogous capture rule. Out-of-order provider replies
// cannot replace a verified head, close a reopened PR, or revive retired work.
func TestLateProviderResultsAndNativeWorkRemainFenced(t *testing.T) {
	ctx := t.Context()
	store := newMemoryStore()
	repo := &Repository{store: store}
	identity := previewIdentity()
	admission := testAdmission(store)
	initial := readPreview(t, repo, identity)
	if _, err := repo.Observe(ctx, initial, observed(identity, "a", false), admission); err != nil {
		t.Fatal(err)
	}
	_, err := repo.Observe(ctx, initial, observed(identity, "a", true), admission)
	requireKind(t, err, errs.KindStateConflict)
	opened, err := repo.Observe(ctx, readPreview(t, repo, identity), observed(identity, "a", true), admission)
	if err != nil {
		t.Fatal(err)
	}
	oldNative, err := opened.OpenCondition(1, 1)
	if err != nil {
		t.Fatal(err)
	}
	duplicate, err := repo.Observe(ctx, opened, observed(identity, "a", true), admission)
	if err != nil {
		t.Fatal(err)
	}
	checkNative(t, store, oldNative, true)
	secondHead, err := repo.Observe(ctx, duplicate, observed(identity, "b", true), admission)
	if err != nil {
		t.Fatal(err)
	}
	phase(t, secondHead, PhaseOpen, 1, 2)
	checkNative(t, store, oldNative, false)
	_, err = repo.Observe(ctx, duplicate, observed(identity, "a", false), admission)
	requireKind(t, err, errs.KindStateConflict)
	oldEnv := ids.New(ids.KindEnvironment)
	bound, err := repo.BindEnvironment(
		ctx,
		secondHead,
		oldEnv,
		[]keyvalue.Condition{store.evidence("/native/environment")},
	)
	if err != nil {
		t.Fatal(err)
	}
	closed, err := repo.ConfirmClosed(ctx, bound, admission)
	if err != nil {
		t.Fatal(err)
	}
	closingGuard, err := closed.CleanupCondition(1)
	if err != nil {
		t.Fatal(err)
	}
	proof := []keyvalue.Condition{store.evidence("/native/complete")}
	lease := fakeLeaseRelease(store)
	// Changing the lease before the final transaction may not retire the
	// generation or release its quota and discovery authority.
	newLease := fakeLeaseRelease(store)
	_, err = repo.CompleteCleanup(ctx, closed, proof, lease)
	requireKind(t, err, errs.KindStateConflict)
	phase(t, readPreview(t, repo, identity), PhaseClosing, 1, 2)
	_, err = repo.CompleteCleanup(ctx, closed, proof, newLease)
	if err != nil {
		t.Fatal(err)
	}
	reopened, err := repo.Observe(ctx, readPreview(t, repo, identity), observed(identity, "c", true), admission)
	if err != nil {
		t.Fatal(err)
	}
	state := phase(t, reopened, PhaseOpen, 2, 1)
	if state.EnvironmentID != "" {
		t.Fatal("reopened preview inherited its retired Environment")
	}
	_, err = repo.ConfirmClosed(ctx, closed, admission)
	requireKind(t, err, errs.KindStateConflict)
	checkNative(t, store, closingGuard, false)
	if _, err := reopened.OpenCondition(1, 2); err == nil {
		t.Fatal("first generation authorized native work on the reopened preview")
	}
}

// TASK-147. A fork, changed credential revision, or missing cleanup proof must
// fail before changing ownership. Credential rotation retires the old capture.
func TestScopeAndCredentialGenerationFence(t *testing.T) {
	ctx := t.Context()
	store := newMemoryStore()
	repo := &Repository{store: store}
	identity := previewIdentity()
	basis := readPreview(t, repo, identity)
	admission := testAdmission(store)
	fork := observed(identity, "a", true)
	fork.HeadRepositoryID++
	_, err := repo.Observe(ctx, basis, fork, admission)
	requireKind(t, err, errs.KindScopeUnauthorized)
	_ = store.evidence("/authority/connection")
	_, err = repo.Observe(ctx, basis, observed(identity, "a", true), admission)
	requireKind(t, err, errs.KindStateConflict)
	current := testAdmission(store)
	current.ConnectionGeneration = 2
	opened, err := repo.Observe(ctx, basis, observed(identity, "a", true), current)
	if err != nil {
		t.Fatal(err)
	}
	rotated := testAdmission(store)
	rotated.ConnectionGeneration = 3
	closing, err := repo.Observe(ctx, opened, observed(identity, "b", true), rotated)
	if err != nil {
		t.Fatal(err)
	}
	state := phase(t, closing, PhaseClosing, 1, 1)
	if state.ConnectionGeneration != 2 || state.HeadSHA != strings.Repeat("a", 40) {
		t.Fatal("credential rotation overwrote old cleanup identity")
	}
	_, err = repo.CompleteCleanup(ctx, closing, nil, workqueue.Change{})
	requireKind(t, err, errs.KindValidationFailed)
}

func previewIdentity() Identity {
	tenant := ids.New(ids.KindTenant)
	return Identity{TenantID: tenant, ProjectID: ids.New(ids.KindProject),
		Connection:   githubconnection.Scope{Kind: ids.KindTenant, ID: tenant},
		ConnectionID: ids.New(githubconnection.IDKind), InstallationID: 31, RepositoryID: 12, Number: 6}
}

func observed(identity Identity, digit string, open bool) Observation {
	return Observation{BaseRepositoryID: identity.RepositoryID, HeadRepositoryID: identity.RepositoryID,
		Number: identity.Number, Open: open, HeadSHA: strings.Repeat(digit, 40)}
}

func testAdmission(store *memoryStore) Admission {
	guard := store.evidence("/authority/connection")
	return Admission{
		ConnectionGeneration: 1,
		PolicyRevision:       guard.ModRevision,
		ProjectLimit:         1,
		Guards:               []keyvalue.Condition{guard},
	}
}

func readPreview(t *testing.T, repository *Repository, identity Identity) Snapshot {
	t.Helper()
	snapshot, err := repository.Read(t.Context(), identity)
	if err != nil {
		t.Fatal(err)
	}
	return snapshot
}

func phase(t *testing.T, snapshot Snapshot, expected Phase, generation, head uint64) State {
	t.Helper()
	state, exists := snapshot.State()
	if !exists || state.Phase != expected || state.Generation != generation || state.HeadRevision != head {
		t.Fatalf("unexpected preview state: %+v", state)
	}
	return state
}

func requireKind(t *testing.T, err error, expected errs.Kind) {
	t.Helper()
	if kind, _ := errs.KindOf(err); kind != expected {
		t.Fatalf("expected %v, got %v", expected, err)
	}
}

func checkNative(t *testing.T, store *memoryStore, condition keyvalue.Condition, expected bool) {
	t.Helper()
	result, err := store.Transact(
		t.Context(),
		[]keyvalue.Condition{condition},
		[]keyvalue.Mutation{put("/native/work", []byte{1})},
	)
	if err != nil || result.Succeeded != expected {
		t.Fatalf("native side effect result = %+v, %v", result, err)
	}
}

type memoryStore struct {
	mu         sync.Mutex
	revision   int64
	values     map[string]keyvalue.KeyValue
	quotaReads chan struct{}
	resume     chan struct{}
}

func newMemoryStore() *memoryStore {
	return &memoryStore{revision: 1, values: make(map[string]keyvalue.KeyValue)}
}

func (store *memoryStore) Get(ctx context.Context, key string) (*keyvalue.GetResult, error) {
	result, err := store.GetMany(ctx, keyvalue.GetManyRequest{Keys: []string{key}})
	if err != nil {
		return nil, err
	}
	if store.quotaReads != nil && strings.HasPrefix(key, root+"project-quotas/") {
		store.quotaReads <- struct{}{}
		<-store.resume
	}
	return &keyvalue.GetResult{Entry: result.Values[0], ReadRevision: result.ReadRevision}, nil
}

func (store *memoryStore) GetMany(_ context.Context, request keyvalue.GetManyRequest) (*keyvalue.GetManyResult, error) {
	store.mu.Lock()
	defer store.mu.Unlock()
	values := make([]*keyvalue.KeyValue, len(request.Keys))
	for index, key := range request.Keys {
		if entry, exists := store.values[key]; exists {
			entry.Value = bytes.Clone(entry.Value)
			values[index] = &entry
		}
	}
	return &keyvalue.GetManyResult{Values: values, ReadRevision: store.revision, ResponseRevision: store.revision}, nil
}

func (store *memoryStore) Range(_ context.Context, request keyvalue.RangeRequest) (*keyvalue.RangeResult, error) {
	store.mu.Lock()
	defer store.mu.Unlock()
	page := keyvalue.RangeResult{ReadRevision: store.revision, ResponseRevision: store.revision}
	for _, row := range store.values {
		if strings.HasPrefix(row.Key, request.Prefix) && row.Key > request.StartExclusive {
			page.Values = append(page.Values, row)
		}
	}
	sort.Slice(page.Values, func(i, j int) bool { return page.Values[i].Key < page.Values[j].Key })
	if int64(len(page.Values)) > request.Limit {
		page.More, page.Values = true, page.Values[:request.Limit]
	}
	return &page, nil
}

func (store *memoryStore) Transact(
	_ context.Context,
	guards []keyvalue.Condition,
	writes []keyvalue.Mutation,
) (keyvalue.TransactionResult, error) {
	store.mu.Lock()
	defer store.mu.Unlock()
	for _, condition := range guards {
		var entry *keyvalue.KeyValue
		if value, exists := store.values[condition.Key]; exists {
			entry = &value
		}
		if !keyvalue.ConditionMatchesRead(condition, entry) {
			return keyvalue.TransactionResult{Revision: store.revision}, nil
		}
	}
	if len(writes) > 0 {
		store.revision++
	}
	for _, write := range writes {
		if write.Type == keyvalue.MutationDelete {
			delete(store.values, write.Key)
		} else {
			store.values[write.Key] = keyvalue.KeyValue{Key: write.Key, Value: write.Value, ModRevision: store.revision}
		}
	}
	return keyvalue.TransactionResult{Succeeded: true, Revision: store.revision}, nil
}

func (store *memoryStore) evidence(key string) keyvalue.Condition {
	store.mu.Lock()
	defer store.mu.Unlock()
	store.revision++
	store.values[key] = keyvalue.KeyValue{Key: key, Value: []byte{1}, ModRevision: store.revision}
	return keyvalue.Condition{Key: key, ModRevision: store.revision}
}

func fakeLeaseRelease(store *memoryStore) workqueue.Change {
	proof := store.evidence("/native/preview-lease-registry")
	return workqueue.Change{
		Conditions: []keyvalue.Condition{proof},
		Mutations:  []keyvalue.Mutation{put(proof.Key, []byte{2})},
	}
}
