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

func TestManagedPostgresRollbackStartTakeoverReopensLateGrant(t *testing.T) {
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
	snapshot.Started, snapshot.StartedRevision, snapshot.StartedProof = nil, 0, workexecution.Input{}
	snapshot.CheckpointRevision = snapshot.OriginalVerificationRevision
	verified := managedPostgresRollbackVerifiedDelivery{
		delivery:   snapshot,
		recordedAt: snapshot.OriginalVerified.ObservedAt,
	}
	for store.revision < snapshot.OriginalVerificationRevision {
		store.commit(t, workqueue.Change{})
	}
	actor := ref.Executor
	actor.Generation++
	at := attempt.Deadline.Add(time.Second)
	lease, err := repository.prepareManagedPostgresRollbackStartTakeover(
		ctx,
		ref,
		store.revision,
		actor,
		verified,
		nil,
		at,
	)
	if err != nil {
		t.Fatal(err)
	}
	lease.Scope.Recovery.Revision = store.commit(t, lease.Change)
	rollbackJoinedMarkVersions(store, lease.Change)
	effect, err := executionplan.ManagedPostgresRollbackEnableEffect(snapshot)
	if err != nil {
		t.Fatal(err)
	}
	record := storedManagedPostgresRollbackEnable{
		Attempt:              ref,
		Effect:               effect,
		RecordedAt:           at.Add(time.Second),
		Takeover:             &lease.Scope,
		VerificationRevision: snapshot.OriginalVerificationRevision,
		VerificationProof:    snapshot.OriginalVerificationProof,
	}
	leaseKey := managedPostgresRollbackStartTakeoverKey(ref.WorkID, actor)
	grantKey := managedPostgresRollbackEnableKey(ref.WorkID)
	grant, err := prepareManagedPostgresRollbackMutation(
		[]keyvalue.Condition{{Key: leaseKey, ModRevision: lease.Scope.Recovery.Revision}, {Key: grantKey}},
		grantKey,
		managedPostgresRollbackEnableKind,
		record,
	)
	if err != nil {
		t.Fatal(err)
	}
	revision := store.commit(t, grant)
	rollbackJoinedMarkVersions(store, grant)
	bound := managedPostgresRollbackAssignment{
		view: workqueue.ResumeView{Attempt: workqueue.AttemptSnapshot{Attempt: attempt}},
	}
	saved, err := repository.readManagedPostgresRollbackEnable(ctx, ref, revision, bound, verified)
	if err != nil || saved.revision != revision || saved.record.Takeover == nil ||
		*saved.record.Takeover != lease.Scope {
		t.Fatalf("late Start grant failed to reopen its exact reservation: %v", err)
	}
	if result, err := store.Transact(ctx, grant.Conditions, grant.Mutations); err != nil || result.Succeeded {
		t.Fatalf("committed Start grant could be issued again: %+v, %v", result, err)
	}
	changed := store.commit(t, workqueue.Change{Mutations: []keyvalue.Mutation{{
		Type: keyvalue.MutationPut, Key: leaseKey, Value: store.at(leaseKey, revision).Value,
	}}})
	if _, err := repository.readManagedPostgresRollbackEnable(ctx, ref, changed, bound, verified); err == nil {
		t.Fatal("late Start grant accepted a substituted lease revision")
	}
}
