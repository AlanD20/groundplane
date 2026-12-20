package backingchange

import (
	"testing"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

func TestManagedPostgresRollbackSwitchTakeoverDispatchReopensExactLease(t *testing.T) {
	ctx := t.Context()
	store, repository, ref, now := nativeCutoverFixture(t)
	base, err := repository.load(ctx, ref, store.revision)
	if err != nil {
		t.Fatal(err)
	}
	direct, _ := rollbackJoinedSource(t, base.state.Plan, ref, now)
	seed, _, _ := seedRollbackJoinedSeam(t, store, repository, base, ref, direct, now)
	attempt := seed.view.Attempt.Attempt
	snapshot, _ := managedPublicationAssignment(t, attempt, base.state.Plan)
	_, approval, err := change.CaptureManagedPostgresRollbackAuthority(
		snapshot.Plan,
		snapshot.ForwardPlan,
		snapshot.ForwardCutover,
		snapshot.Endpoint,
		snapshot.Current,
		snapshot.Original,
		snapshot.OriginalFence.FinishedAt,
	)
	if err != nil {
		t.Fatal(err)
	}
	attempt.Input = approval
	snapshot = stageManagedPublication(t, attempt, snapshot)
	snapshot.Switched, snapshot.SwitchRevision, snapshot.SwitchProof = nil, 0, workexecution.Input{}
	snapshot.CheckpointRevision = snapshot.StartedRevision
	started := managedPostgresRollbackStartedDelivery{delivery: snapshot, recordedAt: snapshot.Started.ObservedAt}
	for store.revision < snapshot.StartedRevision {
		store.commit(t, workqueue.Change{})
	}
	actor := ref.Executor
	actor.Generation++
	at := attempt.Deadline.Add(time.Second)
	lease, err := repository.prepareManagedPostgresRollbackSwitchTakeover(ctx, ref, store.revision, actor, started,
		managedPostgresRollbackSwitchAuthorization{}, nil, at)
	if err != nil {
		t.Fatal(err)
	}
	lease.Scope.Recovery.Revision = store.commit(t, lease.Change)
	rollbackJoinedMarkVersions(store, lease.Change)
	effect, err := executionplan.ManagedPostgresRollbackSwitchEffect(snapshot)
	if err != nil {
		t.Fatal(err)
	}
	record := storedManagedPostgresRollbackSwitchDispatch{
		Attempt:    ref,
		Effect:     effect,
		RecordedAt: at.Add(time.Second),
		Takeover:   &lease.Scope,
	}
	key := managedPostgresRollbackSwitchTakeoverKey(ref.WorkID, actor)
	guards := []keyvalue.Condition{
		{Key: key, ModRevision: lease.Scope.Recovery.Revision},
		{Key: managedPostgresRollbackSwitchDispatchKey(ref.WorkID)},
	}
	dispatch, err := prepareManagedPostgresRollbackMutation(
		guards,
		managedPostgresRollbackSwitchDispatchKey(ref.WorkID),
		managedPostgresRollbackDispatchKind,
		record,
	)
	if err != nil {
		t.Fatal(err)
	}
	revision := store.commit(t, dispatch)
	rollbackJoinedMarkVersions(store, dispatch)
	bound := managedPostgresRollbackAssignment{
		view: workqueue.ResumeView{Attempt: workqueue.AttemptSnapshot{Attempt: attempt}},
	}
	auth, err := repository.readManagedPostgresRollbackSwitchAuthorization(ctx, ref, revision, bound, started)
	if err != nil || auth.dispatchRevision != revision || auth.grantRevision != lease.Scope.Recovery.Revision ||
		auth.dispatch.Takeover == nil || *auth.dispatch.Takeover != lease.Scope {
		t.Fatalf("late dispatch failed to reopen its exact synthetic reservation: %v", err)
	}
	if result, err := store.Transact(ctx, dispatch.Conditions, dispatch.Mutations); err != nil || result.Succeeded {
		t.Fatalf("committed switch dispatch could be consumed again: %+v, %v", result, err)
	}
	replaced := store.commit(t, workqueue.Change{Mutations: []keyvalue.Mutation{{
		Type: keyvalue.MutationPut, Key: key, Value: store.at(key, revision).Value,
	}}})
	if _, err := repository.readManagedPostgresRollbackSwitchAuthorization(ctx, ref, replaced, bound, started); err == nil {
		t.Fatal("late dispatch accepted a different revision of its consumed lease")
	}
}
