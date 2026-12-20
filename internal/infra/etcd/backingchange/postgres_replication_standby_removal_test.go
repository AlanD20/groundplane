package backingchange

import (
	"maps"
	"testing"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

func verifyInterruptedStandbyRemoval(t *testing.T, original *mvccStore, ref AttemptRef, actor workexecution.Identity,
	observed change.PostgresReplicationStandbyRecoveryObservation, custodyRevision int64, at time.Time,
) {
	t.Helper()
	ctx := t.Context()
	store := &mvccStore{records: maps.Clone(original.records), revision: original.revision}
	bounded := &protectedPostgresCleanupStore{mvccStore: store}
	repo, err := NewRepository(bounded)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := repo.PrepareInterruptedPostgresReplicationStandbyRemoval(ctx, ref, store.revision, actor, custodyRevision-1, at); err == nil {
		t.Fatal("another custody revision authorized standby removal")
	}
	prepared, err := repo.PrepareInterruptedPostgresReplicationStandbyRemoval(
		ctx,
		ref,
		store.revision,
		actor,
		custodyRevision,
		at,
	)
	if err != nil || len(prepared.Change.Mutations) != 1 || prepared.Grant.Replay ||
		!prepared.Grant.Observation.Equal(observed) ||
		prepared.Change.Mutations[0].Key != postgresReplicationStandbyRemovalKey(ref.WorkID) {
		t.Fatalf("expected a one-use removal of the exact standby: %v", err)
	}
	revision, err := repo.CommitInterruptedPostgresReplicationStandbyCheckpoint(
		ctx,
		ref,
		actor,
		prepared.Change,
		nil,
		custodyRevision,
		0,
	)
	if err != nil {
		t.Fatal(err)
	}
	verifyProtectedCleanupTransactionArms(t, bounded)
	markFixtureFirstVersion(store, postgresReplicationStandbyRemovalKey(ref.WorkID))
	if _, err := repo.CommitInterruptedPostgresReplicationStandbyCheckpoint(ctx, ref, actor,
		workqueue.Change{Conditions: prepared.Change.Conditions}, nil, 0, 0); err == nil {
		t.Fatal("the grant allowed a second admission from the same observation")
	}
	replay, err := repo.PrepareInterruptedPostgresReplicationStandbyRemoval(
		ctx,
		ref,
		store.revision,
		actor,
		custodyRevision,
		at,
	)
	if err != nil || !replay.Grant.Replay || replay.ReplayRevision != revision ||
		replay.GrantEvidence != prepared.GrantEvidence ||
		len(replay.Change.Mutations) != 0 {
		t.Fatalf("lost removal grant did not reopen readback-only: %v", err)
	}
	if _, err := repo.CommitInterruptedPostgresReplicationStandbyCheckpoint(ctx, ref, actor, replay.Change, nil, custodyRevision, revision); err != nil {
		t.Fatal(err)
	}
	next := actor
	next.AgentID, next.Generation = ids.New(ids.KindAgent), actor.Generation+1
	installPostgresReplicationInterruptionReplacement(t, store, next)
	if _, err := repo.ReadInterruptedPostgresReplicationStandbyRemoval(ctx, ref, store.revision, next, at); err == nil {
		t.Fatal("replacement reopened the old removal before its bounded window expired")
	}
	end := replay.Grant.ExpiresAt
	readback, err := repo.ReadInterruptedPostgresReplicationStandbyRemoval(ctx, ref, store.revision, next, end)
	if err != nil || !readback.RemovalGrant.Replay || readback.RemovalGrant.Actor != actor ||
		!readback.RemovalGrant.Observation.Equal(observed) {
		t.Fatalf("replacement lost the original candidate and removal authority: %v", err)
	}
	verifyInterruptedStandbyRemovalRetry(t, store, ref, readback, end)
	verifyInterruptedStandbyRemoved(t, repo, store, ref, readback, end)
}

func verifyInterruptedStandbyRemoved(t *testing.T, repo *Repository, store *mvccStore, ref AttemptRef,
	scope InterruptedPostgresReplicationStandbyRemoval, at time.Time,
) {
	t.Helper()
	ctx, actor := t.Context(), scope.Replacement
	absent := change.PostgresReplicationStandbyRecoveryObservation{CreateRevision: scope.Create.Revision,
		CreatedRevision: scope.CreatedRevision, LaunchRevision: scope.LaunchRevision, State: change.PostgresReplicationStandbyAbsent,
		ObservedAt: at, AccessVolumePresent: scope.RemovalGrant.Observation.AccessVolumePresent}
	if _, err := repo.PrepareInterruptedPostgresReplicationStandbyObservation(ctx, ref, store.revision, actor, absent, at); err == nil {
		t.Fatal("replacement bypassed a consumed removal with an independent observation")
	}
	removed := change.PostgresReplicationStandbyRemoved{
		GrantRevision: scope.RemovalGrant.Revision,
		Actor:         actor,
		Observation:   absent,
	}
	wrong := removed
	wrong.Observation.AccessVolumePresent = !absent.AccessVolumePresent
	if _, err := repo.PrepareInterruptedPostgresReplicationStandbyRemoved(ctx, ref, store.revision, actor, wrong, at); err == nil {
		t.Fatal("changed access-volume custody was accepted as candidate-only removal")
	}
	wrong = removed
	wrong.Observation.CreatedRevision++
	if _, err := repo.PrepareInterruptedPostgresReplicationStandbyRemoved(ctx, ref, store.revision, actor, wrong, at); err == nil {
		t.Fatal("a different candidate's absence was accepted as exact removal")
	}
	receipt, err := repo.PrepareInterruptedPostgresReplicationStandbyRemoved(
		ctx,
		ref,
		store.revision,
		actor,
		removed,
		at,
	)
	if err != nil || len(receipt.Change.Mutations) != 1 ||
		receipt.Change.Mutations[0].Key != postgresReplicationStandbyRemovedKey(ref.WorkID) {
		t.Fatalf("expected a single exact absence receipt: %v", err)
	}
	revision, err := repo.CommitInterruptedPostgresReplicationStandbyCheckpoint(
		ctx,
		ref,
		actor,
		receipt.Change,
		nil,
		scope.RemovalGrant.Revision,
		0,
	)
	if err != nil {
		t.Fatal(err)
	}
	markFixtureFirstVersion(store, postgresReplicationStandbyRemovedKey(ref.WorkID))
	late := at.Add(time.Hour)
	replay, err := repo.PrepareInterruptedPostgresReplicationStandbyRemoved(
		ctx,
		ref,
		store.revision,
		actor,
		removed,
		late,
	)
	if err != nil || replay.ReplayRevision != revision || replay.Evidence != receipt.Evidence ||
		len(replay.Change.Mutations) != 0 {
		t.Fatalf("lost standby removal receipt did not replay by value: %v", err)
	}
	if _, err := repo.CommitInterruptedPostgresReplicationStandbyCheckpoint(ctx, ref, actor, replay.Change, nil, scope.RemovalGrant.Revision, revision); err != nil {
		t.Fatal(err)
	}
	if _, err := repo.ReadInterruptedPostgresReplicationProtectedSource(ctx, ref, store.revision, actor, late); err == nil {
		t.Fatal("standby absence bypassed outstanding access-volume custody")
	}
	if _, err := repo.ReadInterruptedPostgresReplicationSlot(ctx, ref, store.revision, actor, late); err == nil {
		t.Fatal("standby removal receipt authorized Slot cleanup")
	}
	verifyInterruptedStandbyAccessRetirement(t, store, ref, actor, revision, late)
}
