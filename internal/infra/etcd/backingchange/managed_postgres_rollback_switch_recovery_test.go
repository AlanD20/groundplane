package backingchange

import (
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

func TestManagedPostgresRollbackSwitchRecoveryReopensExactConsumedActivation(t *testing.T) {
	ctx := t.Context()
	store, repository, ref, now := nativeCutoverFixture(t)
	startRevision := store.revision
	grantRevision := store.commit(t, workqueue.Change{})
	dispatchRevision := store.commit(t, workqueue.Change{})
	authorization := managedPostgresRollbackSwitchAuthorization{
		grant: storedManagedPostgresRollbackSwitch{
			StartedRevision: startRevision,
			StartedProof:    testInput("a"),
		},
		dispatch:      storedManagedPostgresRollbackSwitchDispatch{RecordedAt: now},
		grantRevision: grantRevision, dispatchRevision: dispatchRevision,
	}
	actor := ref.Executor
	actor.Generation++
	lease := managedPostgresRollbackSwitchLease(ref, actor, authorization)
	lease.AdmittedAt = now.Add(time.Hour)
	lease.ExpiresAt = lease.AdmittedAt.Add(managedPostgresRollbackServingRecoveryWindow)
	key := managedPostgresRollbackSwitchRecoveryKey(ref.WorkID, actor)
	prepared, err := prepareManagedPostgresRollbackMutation(nil, key, managedPostgresRollbackSwitchRecoveryKind, lease)
	if err != nil {
		t.Fatal(err)
	}
	revision := store.commit(t, prepared)
	rollbackJoinedMarkVersions(store, prepared)
	recovery := executionplan.ManagedPostgresRollbackServingRecovery{Actor: actor, Revision: revision,
		AdmittedAt: lease.AdmittedAt, ExpiresAt: lease.ExpiresAt}
	guard, err := repository.verifyManagedPostgresRollbackSwitchRecovery(ctx, ref, revision, authorization, recovery)
	if err != nil || guard != (keyvalue.Condition{Key: key, ModRevision: revision}) {
		t.Fatalf("readback did not bind the exact consumed activation lease: %+v, %v", guard, err)
	}
	wrong := authorization
	wrong.grant.StartedProof = testInput("b")
	if _, err := repository.verifyManagedPostgresRollbackSwitchRecovery(ctx, ref, revision, wrong, recovery); err == nil {
		t.Fatal("lease accepted a substituted Start proof")
	}
	foreign := recovery
	foreign.Actor.HostID = ids.New(ids.KindHost)
	if _, err := repository.verifyManagedPostgresRollbackSwitchRecovery(ctx, ref, revision, authorization, foreign); err == nil {
		t.Fatal("lease accepted readback from a different host")
	}
	replaced := store.commit(t, prepared)
	rollbackJoinedMarkVersions(store, prepared)
	if _, err := repository.verifyManagedPostgresRollbackSwitchRecovery(ctx, ref, replaced, authorization, recovery); err == nil {
		t.Fatal("a newer write at the same lease key replaced the accepted evidence")
	}
}
