package backingchange

import (
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

func TestManagedPostgresRollbackOriginalRecoveryLeasePinsFenceAndUnusedStart(t *testing.T) {
	ctx := t.Context()
	store, repository, ref, now := nativeCutoverFixture(t)
	fence := managedPostgresRollbackFencedDelivery{
		delivery: executionplan.ManagedPostgresRollbackAssignment{
			FenceRevision: store.revision,
			FenceProof:    testInput("a"),
		},
		recordedAt: now,
	}
	actor := ref.Executor
	actor.Generation++
	at := now.Add(time.Hour)
	key := managedPostgresRollbackOriginalRecoveryKey(ref.WorkID, actor)
	enableKey := managedPostgresRollbackEnableKey(ref.WorkID)
	lease := managedPostgresRollbackOriginalRecoveryLease(ref, actor, fence)
	prepared, recovery, err := repository.prepareManagedPostgresRollbackTakeoverLease(
		ctx,
		store.revision,
		key,
		managedPostgresRollbackOriginalRecoveryKind,
		enableKey,
		managedPostgresRollbackOriginalKey(ref.WorkID),
		lease,
		fence.delivery.FenceRevision,
		now,
		nil,
		at,
	)
	if err != nil {
		t.Fatal(err)
	}
	recovery.Revision = store.commit(t, prepared.Change)
	rollbackJoinedMarkVersions(store, prepared.Change)
	if guard, err := repository.verifyManagedPostgresRollbackOriginalRecovery(ctx, ref, recovery.Revision, fence, recovery); err != nil ||
		guard != (keyvalue.Condition{Key: key, ModRevision: recovery.Revision}) {
		t.Fatalf("readback did not pin the original fence: %+v, %v", guard, err)
	}
	changed := fence
	changed.delivery.FenceProof = testInput("b")
	if _, err := repository.verifyManagedPostgresRollbackOriginalRecovery(ctx, ref, recovery.Revision, changed, recovery); err == nil {
		t.Fatal("original readback accepted a replaced fence proof")
	}
	renewal, _, err := repository.prepareManagedPostgresRollbackTakeoverLease(
		ctx,
		store.revision,
		key,
		managedPostgresRollbackOriginalRecoveryKind,
		enableKey,
		managedPostgresRollbackOriginalKey(ref.WorkID),
		lease,
		fence.delivery.FenceRevision,
		now,
		nil,
		recovery.ExpiresAt,
	)
	if err != nil {
		t.Fatal(err)
	}
	store.commit(t, workqueue.Change{Mutations: []keyvalue.Mutation{{
		Type: keyvalue.MutationPut, Key: enableKey, Value: []byte("competing Start grant"),
	}}})
	if result, err := store.Transact(ctx, renewal.Change.Conditions, renewal.Change.Mutations); err != nil ||
		result.Succeeded {
		t.Fatalf("renewal raced past an issued Start grant: %+v, %v", result, err)
	}
}
