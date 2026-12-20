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

func TestManagedPostgresRollbackStartedRecoveryBindsLateObservationAndLease(t *testing.T) {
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
	observed := *snapshot.Started
	snapshot.Switched, snapshot.SwitchRevision, snapshot.SwitchProof = nil, 0, workexecution.Input{}
	snapshot.Started, snapshot.StartedRevision, snapshot.StartedProof = nil, 0, workexecution.Input{}
	snapshot.CheckpointRevision = snapshot.OriginalVerificationRevision
	verified := managedPostgresRollbackVerifiedDelivery{
		delivery:   snapshot,
		recordedAt: snapshot.OriginalVerified.ObservedAt,
	}
	effect, err := executionplan.ManagedPostgresRollbackEnableEffect(snapshot)
	if err != nil {
		t.Fatal(err)
	}
	grant := managedPostgresRollbackEnable{revision: observed.GrantRevision,
		record: storedManagedPostgresRollbackEnable{Effect: effect, RecordedAt: snapshot.OriginalVerified.ObservedAt,
			VerificationRevision: snapshot.OriginalVerificationRevision, VerificationProof: snapshot.OriginalVerificationProof}}
	for store.revision < grant.revision {
		store.commit(t, workqueue.Change{})
	}
	actor := ref.Executor
	actor.Generation++
	lease := managedPostgresRollbackStartedLease(ref, actor, grant)
	lease.AdmittedAt = attempt.Deadline.Add(time.Second)
	lease.ExpiresAt = lease.AdmittedAt.Add(managedPostgresRollbackServingRecoveryWindow)
	key := managedPostgresRollbackStartedRecoveryKey(ref.WorkID, actor)
	prepared, err := prepareManagedPostgresRollbackMutation(nil, key, managedPostgresRollbackStartedRecoveryKind, lease)
	if err != nil {
		t.Fatal(err)
	}
	leaseRevision := store.commit(t, prepared)
	rollbackJoinedMarkVersions(store, prepared)
	observed.Recovery = executionplan.ManagedPostgresRollbackServingRecovery{Actor: actor, Revision: leaseRevision,
		AdmittedAt: lease.AdmittedAt, ExpiresAt: lease.ExpiresAt}
	observed.ObservedAt = lease.AdmittedAt.Add(time.Second)
	at := observed.ObservedAt.Add(time.Second)
	if err := validateManagedPostgresRollbackStarted(attempt, verified, grant, observed, at); err != nil {
		t.Fatalf("late observation of the authorized Start was rejected: %v", err)
	}
	lateStart := observed
	lateStart.OriginalStartedAt = attempt.Deadline
	if err := validateManagedPostgresRollbackStarted(attempt, verified, grant, lateStart, at); err == nil {
		t.Fatal("late process Start was accepted")
	}
	if _, err := repository.verifyManagedPostgresRollbackStartedRecovery(ctx, ref, leaseRevision, grant, observed.Recovery); err != nil {
		t.Fatal(err)
	}
	replaced := store.commit(t, workqueue.Change{Mutations: []keyvalue.Mutation{{
		Type: keyvalue.MutationPut, Key: key, Value: store.at(key, leaseRevision).Value,
	}}})
	if _, err := repository.verifyManagedPostgresRollbackStartedRecovery(ctx, ref, replaced, grant, observed.Recovery); err == nil {
		t.Fatal("new revision of the same lease replaced the original evidence")
	}
}
