package backingchange

import (
	"context"
	"testing"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/environmentpath"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/backingservices"
	"github.com/AlanD20/groundplane/internal/infra/etcd/backupruntime"
	"github.com/AlanD20/groundplane/internal/infra/etcd/hierarchy"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

// BAK-24: an identical consumer lock recreated at a newer revision must not
// authorize an effect, regardless of whether forward progress already exists.
func TestCutoverRejectsRecreatedConsumerLock(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	for _, started := range []bool{false, true} {
		store, repository, ref, now := nativeCutoverFixture(t)
		initial, err := repository.load(ctx, ref, store.revision)
		if err != nil {
			t.Fatal(err)
		}
		var consumerLock string
		for _, lock := range initial.state.Locks {
			if lock.EnvironmentID != initial.state.Plan.Environment {
				consumerLock = hierarchy.EnvironmentOperationLockKey(lock.EnvironmentID)
			}
		}
		sequence := uint64(1)
		if started {
			commitCutoverEffect(t, store, repository, ref, sequence, now)
			sequence++
		}
		original := store.at(consumerLock, store.revision)
		if original == nil || original.ModRevision != initial.stateRevision {
			t.Fatal("consumer lock was not atomically published with the native cutover")
		}
		prepared, err := repository.PrepareGrant(ctx, ref, store.revision, sequence, now.Add(3*time.Second))
		if err != nil {
			t.Fatal(err)
		}
		store.commit(
			t,
			workqueue.Change{Mutations: []keyvalue.Mutation{{Type: keyvalue.MutationDelete, Key: consumerLock}}},
		)
		store.commit(
			t,
			workqueue.Change{
				Mutations: []keyvalue.Mutation{{Type: keyvalue.MutationPut, Key: consumerLock, Value: original.Value}},
			},
		)
		result, err := store.Transact(ctx, prepared.Change.Conditions, prepared.Change.Mutations)
		if err != nil || result.Succeeded {
			t.Fatalf("stale work acquired a grant after consumer lock replacement: %#v, %v", result, err)
		}
		if _, err := repository.PrepareGrant(ctx, ref, store.revision, sequence, now.Add(3*time.Second)); err == nil {
			t.Fatal("fresh read treated recreated lock bytes as original ownership")
		}
	}
}

// BAK-24: an already published effect cannot replay forward permission after
// its saved consumer reservation is replaced, even with the same bytes.
func TestPendingCutoverGrantRejectsRecreatedConsumerReservation(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	store, repository, ref, now := nativeCutoverFixture(t)
	initial, err := repository.load(ctx, ref, store.revision)
	if err != nil {
		t.Fatal(err)
	}
	var reservationKey string
	for _, lock := range initial.state.Locks {
		if lock.EnvironmentID != initial.state.Plan.Environment {
			reservationKey = workqueue.TaskReservationKey(workexecution.Claim{ScopeID: lock.EnvironmentID})
		}
	}
	grant, err := repository.PrepareGrant(ctx, ref, store.revision, 1, now)
	if err != nil {
		t.Fatal(err)
	}
	grantRevision := store.commit(t, grant.Change)
	prepared, err := repository.PrepareGrant(ctx, ref, store.revision, 1, now.Add(time.Second))
	if err != nil || prepared.ReplayRevision != grantRevision {
		t.Fatalf("replay original grant: %#v, %v", prepared, err)
	}
	original := store.at(reservationKey, store.revision)
	if original == nil || original.ModRevision != initial.stateRevision {
		t.Fatal("consumer reservation was not atomically published with the native cutover")
	}
	store.commit(
		t,
		workqueue.Change{Mutations: []keyvalue.Mutation{{Type: keyvalue.MutationDelete, Key: reservationKey}}},
	)
	store.commit(
		t,
		workqueue.Change{
			Mutations: []keyvalue.Mutation{{Type: keyvalue.MutationPut, Key: reservationKey, Value: original.Value}},
		},
	)
	result, err := store.Transact(ctx, prepared.Change.Conditions, prepared.Change.Mutations)
	if err != nil || result.Succeeded {
		t.Fatalf("stale replay was authorized after reservation replacement: %#v, %v", result, err)
	}
	if _, err := repository.PrepareGrant(ctx, ref, store.revision, 1, now.Add(time.Second)); err == nil {
		t.Fatal("fresh read treated recreated reservation bytes as original ownership")
	}
}

// BAK-24: partial execution retains every lock. Only verified serving may
// release both environments in the same commit as successful native completion.
func TestVerifiedCompletionReleasesAllCutoverLocksAndRewritesEpochs(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	store, repository, ref, now := nativeCutoverFixture(t)
	initial, err := repository.load(ctx, ref, store.revision)
	if err != nil {
		t.Fatal(err)
	}
	for sequence := uint64(1); sequence <= 6; sequence++ {
		loaded, err := repository.load(ctx, ref, store.revision)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := repository.prepareSuccessfulRelease(ctx, ref, loaded); err == nil {
			t.Fatalf("partial cutover released lifecycle locks before effect %d", sequence)
		}
		commitCutoverEffect(t, store, repository, ref, sequence, now.Add(time.Duration(2*sequence)*time.Second))
	}
	revision := store.revision
	loaded, err := repository.load(ctx, ref, revision)
	if err != nil {
		t.Fatal(err)
	}
	completed, err := repository.prepareSuccessfulRelease(ctx, ref, loaded)
	if err != nil {
		t.Fatal(err)
	}
	view, err := repository.work.ReadResumeAt(ctx, ref.TaskID, ref.WorkID, ref.AttemptID, ref.Executor, revision)
	if err != nil {
		t.Fatal(err)
	}
	native, err := repository.work.ReadCompletionAt(ctx, view)
	if err != nil {
		t.Fatal(err)
	}
	native.Result = workexecution.Completion{
		Outcome:        workexecution.Succeeded,
		EffectsSettled: true,
		Evidence:       testInput("b"),
	}
	native.At = now.Add(time.Minute)
	terminal, err := workqueue.PrepareCompletion(native)
	if err != nil {
		t.Fatal(err)
	}
	terminal.Conditions, err = keyvalue.MergeExactGuards(completed.Conditions, terminal.Conditions)
	if err != nil {
		t.Fatal(err)
	}
	terminal.Mutations = append(terminal.Mutations, completed.Mutations...)
	settledRevision := store.commit(t, terminal)
	for _, lock := range initial.state.Locks {
		if remaining := store.at(hierarchy.EnvironmentOperationLockKey(lock.EnvironmentID), settledRevision); remaining != nil {
			t.Fatalf("native success left a lifecycle lock: %#v", remaining)
		}
		epoch := store.at(hierarchy.EnvironmentMutationEpochKey(lock.EnvironmentID), settledRevision)
		if epoch == nil || epoch.ModRevision != settledRevision {
			t.Fatalf("native success did not rewrite each lifecycle epoch: %#v", epoch)
		}
	}
	if _, err := repository.Read(ctx, ref, settledRevision); err != nil {
		t.Fatalf("released locks lost retained cutover evidence: %v", err)
	}
}

func commitCutoverEffect(
	t *testing.T,
	store *mvccStore,
	repository *Repository,
	ref AttemptRef,
	sequence uint64,
	at time.Time,
) {
	t.Helper()
	ctx := context.Background()
	grant, err := repository.PrepareGrant(ctx, ref, store.revision, sequence, at)
	if err != nil {
		t.Fatal(err)
	}
	grantRevision := store.commit(t, grant.Change)
	receipt := change.Receipt{Effect: grant.Effect, Proof: testInput("b"),
		Observed: grant.Effect.Target, ObservedEndpointEpoch: grant.Effect.EndpointEpoch}
	if grant.Effect.Step == change.VerifyCandidate {
		receipt.Observed.Runtime = testInput("c")
	}
	prepared, err := repository.PrepareReceipt(ctx, ref, store.revision,
		Report{Receipt: receipt, GrantRevision: grantRevision}, at.Add(time.Second))
	if err != nil {
		t.Fatal(err)
	}
	store.commit(t, prepared.Change)
}

func seedLockHierarchy(
	t *testing.T,
	store *mvccStore,
	plan change.Plan,
	now time.Time,
) (backingservices.BackupOwner, workexecution.Scope) {
	t.Helper()
	project := hierarchy.ProjectRecord{
		ID:   plan.BackingProject,
		Kind: hierarchy.ProjectKindBacking,
		Name: "database",
		Slug: "database",
	}
	tenant := hierarchy.TenantRecord{ID: ids.New(ids.KindTenant), Name: "tenant", Slug: "tenant"}
	consumerProject := hierarchy.ProjectRecord{ID: ids.New(ids.KindProject), TenantID: tenant.ID,
		Kind: hierarchy.ProjectKindTenant, Name: "application", Slug: "application"}
	backingEnvironment := testEnvironment(t, project, plan.Environment, "main", "10.20.0.0/24", now)
	consumerEnvironment := testEnvironment(
		t,
		consumerProject,
		ids.New(ids.KindEnvironment),
		"prod",
		"10.30.0.0/24",
		now,
	)
	ownerKey := hierarchy.ProjectKey(plan.BackingProject)
	var writes []keyvalue.Mutation
	introduce := func(key string, raw []byte, err error) {
		t.Helper()
		if err != nil {
			t.Fatalf("encode hierarchy fixture %s: %v", key, err)
		}
		writes = append(writes, keyvalue.Mutation{Type: keyvalue.MutationPut, Key: key, Value: raw})
	}
	raw, err := hierarchy.EncodeProject(project)
	introduce(ownerKey, raw, err)
	raw, err = hierarchy.EncodeProject(consumerProject)
	introduce(hierarchy.ProjectKey(consumerProject.ID), raw, err)
	raw, err = hierarchy.EncodeTenant(tenant)
	introduce(hierarchy.TenantKey(tenant.ID), raw, err)
	for _, environment := range []hierarchy.EnvironmentRecord{backingEnvironment, consumerEnvironment} {
		raw, err = hierarchy.EncodeEnvironment(environment)
		introduce(hierarchy.EnvironmentKey(environment.ID), raw, err)
		raw, err = backupruntime.EncodeEnvironmentMutationEpochRecord(
			backupruntime.EnvironmentMutationEpochRecord{EnvironmentID: environment.ID},
		)
		introduce(hierarchy.EnvironmentMutationEpochKey(environment.ID), raw, err)
	}
	ownerRevision := store.commit(t, workqueue.Change{Mutations: writes})
	return backingservices.BackupOwner{
		Record: backingservices.Record{
			ProjectID:     plan.BackingProject,
			EnvironmentID: plan.Environment,
			ServiceID:     plan.Service,
		},
		Project: project, Environment: backingEnvironment,
		ReadRevision: ownerRevision, Conditions: []keyvalue.Condition{{Key: ownerKey, ModRevision: ownerRevision}},
	}, workexecution.Scope{TenantID: tenant.ID, ProjectID: consumerProject.ID, EnvironmentID: consumerEnvironment.ID}
}

func testEnvironment(
	t *testing.T,
	project hierarchy.ProjectRecord,
	id, name, pool string,
	now time.Time,
) hierarchy.EnvironmentRecord {
	t.Helper()
	environment, err := hierarchy.NewProvisioningEnvironment(
		environmentpath.DefaultVolumeRoot,
		project,
		id,
		name,
		pool,
		ids.New(ids.KindTask),
		now,
	)
	if err != nil {
		t.Fatal(err)
	}
	ready, err := hierarchy.CompleteEnvironmentProvisioning(environment, environment.CreateTaskID, true)
	if err != nil {
		t.Fatal(err)
	}
	return ready
}
