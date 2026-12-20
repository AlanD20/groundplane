package backingchange

import (
	"maps"
	"testing"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
)

func verifyInterruptedStandbyAccessRetirement(
	t *testing.T,
	original *mvccStore,
	ref AttemptRef,
	actor workexecution.Identity,
	removedRevision int64,
	at time.Time,
) {
	t.Helper()
	ctx := t.Context()
	store := &mvccStore{records: maps.Clone(original.records), revision: original.revision}
	repo, err := NewRepository(&protectedPostgresCleanupStore{mvccStore: store})
	if err != nil {
		t.Fatal(err)
	}
	scope, err := repo.ReadInterruptedPostgresReplicationStandbyAccessRetirement(ctx, ref, store.revision, actor, at)
	if err != nil || scope.RemovedRevision != removedRevision || scope.RemovedEvidence.Validate() != nil {
		t.Fatalf("expected the exact standby removal receipt: %v", err)
	}
	if _, err := repo.PrepareInterruptedPostgresReplicationStandbyAccessRetirement(ctx, ref, store.revision, actor, removedRevision-1, at); err == nil {
		t.Fatal("an unrelated standby removal unlocked access custody")
	}
	if _, err := repo.PrepareInterruptedPostgresReplicationStandbyAccessRetirement(ctx, ref, store.revision,
		actor, removedRevision, scope.RemovalGrant.ExpiresAt.Add(-time.Millisecond)); err == nil {
		t.Fatal("access retirement overlapped a possible delayed standby removal")
	}
	prepare := func() PreparedInterruptedPostgresReplicationStandbyAccessRetirement {
		t.Helper()
		prepared, err := repo.PrepareInterruptedPostgresReplicationStandbyAccessRetirement(
			ctx,
			ref,
			store.revision,
			actor,
			removedRevision,
			at,
		)
		if err != nil {
			t.Fatalf(
				"standby access grant admission failed after removing candidate at revision %d: %v",
				removedRevision,
				err,
			)
		}
		return prepared
	}
	prepared, competing := prepare(), prepare()
	if prepared.Grant.Replay || prepared.Grant.RemovedRevision != removedRevision ||
		prepared.Grant.RemovedEvidence != scope.RemovedEvidence ||
		len(prepared.Change.Mutations) != 1 ||
		prepared.Change.Mutations[0].Key != postgresReplicationStandbyAccessRetirementKey(ref.WorkID) {
		t.Fatal("new grant did not bind exact retained standby access")
	}
	grantRevision, err := repo.CommitInterruptedPostgresReplicationStandbyCheckpoint(
		ctx,
		ref,
		actor,
		prepared.Change,
		nil,
		removedRevision,
		0,
	)
	if err != nil || grantRevision <= removedRevision {
		t.Fatalf("exact standby access grant failed to commit: %v", err)
	}
	markFixtureFirstVersion(store, postgresReplicationStandbyAccessRetirementKey(ref.WorkID))
	if _, err := repo.CommitInterruptedPostgresReplicationStandbyCheckpoint(ctx, ref, actor, competing.Change, nil, removedRevision, 0); err == nil {
		t.Fatal("concurrent worker acquired another standby access retirement grant")
	}
	if replay := prepare(); !replay.Grant.Replay || replay.ReplayRevision != grantRevision ||
		replay.Evidence != prepared.Evidence ||
		len(replay.Change.Mutations) != 0 {
		t.Fatal("replay authorized a second access retirement dispatch")
	}
	verifyInterruptedStandbyAccessRetry(t, store, ref, actor, prepared.Grant.ExpiresAt.Add(time.Second))
	actor.AgentID, actor.Generation = ids.New(ids.KindAgent), actor.Generation+1
	installPostgresReplicationInterruptionReplacement(t, store, actor)
	if _, err := repo.ReadInterruptedPostgresReplicationStandbyAccessRetirement(ctx, ref, store.revision, actor, at); err == nil {
		t.Fatal("replacement reopened the live access retirement grant")
	}
	at = prepared.Grant.ExpiresAt
	placement := scope.Create.Preflight.Placement
	retired := change.PostgresReplicationStandbyAccessRetired{GrantRevision: grantRevision, Actor: actor,
		AccessVolume: placement.AccessVolume, AccessStorage: placement.AccessStorage, ObservedAt: at}
	bad := retired
	bad.AccessStorage.Inode++
	if _, err := repo.PrepareInterruptedPostgresReplicationStandbyAccessRetired(ctx, ref, store.revision, actor, bad, at); err == nil {
		t.Fatal("a replacement access inode was accepted")
	}
	receipt, err := repo.PrepareInterruptedPostgresReplicationStandbyAccessRetired(
		ctx,
		ref,
		store.revision,
		actor,
		retired,
		at,
	)
	if err != nil || len(receipt.Change.Mutations) != 1 ||
		receipt.Change.Mutations[0].Key != postgresReplicationStandbyAccessRetiredKey(ref.WorkID) {
		t.Fatalf("verified access absence did not produce the exact receipt: %v", err)
	}
	receiptRevision, err := repo.CommitInterruptedPostgresReplicationStandbyCheckpoint(
		ctx,
		ref,
		actor,
		receipt.Change,
		nil,
		grantRevision,
		0,
	)
	if err != nil || receiptRevision <= grantRevision {
		t.Fatalf("access receipt failed CAS: %v", err)
	}
	markFixtureFirstVersion(store, postgresReplicationStandbyAccessRetiredKey(ref.WorkID))
	replay, err := repo.PrepareInterruptedPostgresReplicationStandbyAccessRetired(
		ctx,
		ref,
		store.revision,
		actor,
		retired,
		at.Add(time.Hour),
	)
	if err != nil || replay.ReplayRevision != receiptRevision || replay.Evidence != receipt.Evidence ||
		len(replay.Change.Mutations) != 0 {
		t.Fatalf("exact immutable access receipt did not replay: %v", err)
	}
	loaded, err := repo.load(ctx, ref, store.revision)
	if err != nil || !loaded.view.ActiveAttempt || loaded.view.Attempt.Attempt.FinishedAt != nil {
		t.Fatalf("access receipt released the original Work claim: %v", err)
	}
	verifyPostgresProtectedSourceAfterStandbyAccess(t, repo, store, ref, actor, receiptRevision, at)
}
