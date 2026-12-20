package backingchange

import (
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

func TestManagedPostgresRollbackFencedRecoveryPinsShutdownAdmission(t *testing.T) {
	ctx := t.Context()
	store, repository, ref, now := nativeCutoverFixture(t)
	preflight := store.revision
	grantRevision := store.revision + 1
	disabledRevision, shutdownRevision := grantRevision+1, grantRevision+2
	closure := managedPostgresRollbackFenceClosure{grant: managedPostgresRollbackFence{
		revision: grantRevision, record: storedManagedPostgresRollbackFenceGrant{PreflightRevision: preflight, PreflightProof: testInput("a")},
	}, actions: postgresFenceActions{DisabledRevision: disabledRevision, ShutdownRevision: shutdownRevision, ShutdownAt: now}}
	actor := ref.Executor
	actor.Generation++
	lease := managedPostgresRollbackFencedLease(ref, actor, closure)
	lease.Scope.Recovery.AdmittedAt = now.Add(time.Hour)
	lease.Scope.Recovery.ExpiresAt = lease.Scope.Recovery.AdmittedAt.Add(managedPostgresRollbackServingRecoveryWindow)
	for store.revision < shutdownRevision {
		store.commit(t, workqueue.Change{})
	}
	key := managedPostgresRollbackFencedRecoveryKey(ref.WorkID, actor)
	prepared, err := prepareManagedPostgresRollbackMutation(nil, key, managedPostgresRollbackFencedRecoveryKind, lease)
	if err != nil {
		t.Fatal(err)
	}
	leaseRevision := store.commit(t, prepared)
	rollbackJoinedMarkVersions(store, prepared)
	recovery := lease.Scope.Recovery
	recovery.Revision = leaseRevision
	if _, err := repository.verifyManagedPostgresRollbackFencedRecovery(ctx, ref, leaseRevision, closure, recovery); err != nil {
		t.Fatalf("admitted fence recovery did not reopen: %v", err)
	}
	for _, changed := range []postgresFenceActions{
		{DisabledRevision: disabledRevision, ShutdownRevision: shutdownRevision, ShutdownAt: now.Add(time.Second)},
		{DisabledRevision: disabledRevision - 1, ShutdownRevision: shutdownRevision, ShutdownAt: now},
		{DisabledRevision: disabledRevision, ShutdownRevision: shutdownRevision - 1, ShutdownAt: now},
	} {
		current := closure
		current.actions = changed
		if _, err := repository.verifyManagedPostgresRollbackFencedRecovery(ctx, ref, leaseRevision, current, recovery); err == nil {
			t.Fatalf("fenced recovery accepted substituted shutdown authority: %+v", changed)
		}
	}
	replacement := store.commit(t, prepared)
	rollbackJoinedMarkVersions(store, prepared)
	if _, err := repository.verifyManagedPostgresRollbackFencedRecovery(ctx, ref, replacement, closure, recovery); err == nil {
		t.Fatal("late readback accepted a substituted lease revision")
	}
}
