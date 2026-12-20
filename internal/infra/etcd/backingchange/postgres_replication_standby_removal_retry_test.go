package backingchange

import (
	"maps"
	"testing"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/ids"
)

func verifyInterruptedStandbyRemovalRetry(t *testing.T, original *mvccStore, ref AttemptRef,
	prior InterruptedPostgresReplicationStandbyRemoval, at time.Time,
) {
	t.Helper()
	ctx := t.Context()
	store := &mvccStore{records: maps.Clone(original.records), revision: original.revision}
	repo, err := NewRepository(&protectedPostgresCleanupStore{mvccStore: store})
	if err != nil {
		t.Fatal(err)
	}
	actor := prior.Replacement
	retry := change.PostgresReplicationStandbyRemovalRetry{
		PriorGrantRevision: prior.RemovalGrant.Revision,
		Actor:              actor,
		Observation:        prior.RemovalGrant.Observation,
	}
	retry.Observation.ObservedAt = at
	if retry.Observation.State == change.PostgresReplicationStandbyAbsent {
		if _, err := repo.PrepareInterruptedPostgresReplicationStandbyRemovalRetry(ctx, ref, store.revision, actor, retry, at); err == nil {
			t.Fatal("an absent standby obtained a fresh removal grant")
		}
		return
	}
	wrong := retry
	wrong.Observation.CreatedAt = wrong.Observation.CreatedAt.Add(time.Millisecond)
	if _, err := repo.PrepareInterruptedPostgresReplicationStandbyRemovalRetry(ctx, ref, store.revision, actor, wrong, at); err == nil {
		t.Fatal("changed standby custody obtained a fresh removal grant")
	}
	wrong = retry
	wrong.Observation.ObservedAt = at.Add(-time.Nanosecond)
	if _, err := repo.PrepareInterruptedPostgresReplicationStandbyRemovalRetry(ctx, ref, store.revision, actor, wrong, at); err == nil {
		t.Fatal("readback obtained a successor before the old removal grant expired")
	}
	first := verifyInterruptedStandbyRemovalRetryRound(t, store, repo, ref, retry, at)
	actor.AgentID, actor.Generation = ids.New(ids.KindAgent), actor.Generation+1
	installPostgresReplicationInterruptionReplacement(t, store, actor)
	if _, err := repo.ReadInterruptedPostgresReplicationStandbyRemoval(ctx, ref, store.revision, actor, at); err == nil {
		t.Fatal("a replacement opened readback before the retry expired")
	}
	secondAt := first.RemovalGrant.ExpiresAt
	retry.Actor = actor
	retry.PriorGrantRevision, retry.Observation = first.RemovalGrant.Revision, first.RemovalGrant.Observation
	retry.Observation.ObservedAt = secondAt
	second := verifyInterruptedStandbyRemovalRetryRound(t, store, repo, ref, retry, secondAt)
	if second.RemovalRetryPrior.Revision != first.RemovalGrant.Revision ||
		second.CustodyEvidence != prior.CustodyEvidence {
		t.Fatal("standby retry lost its predecessor or original evidence")
	}
	absent := change.PostgresReplicationStandbyRecoveryObservation{CreateRevision: second.Create.Revision,
		CreatedRevision: second.CreatedRevision, LaunchRevision: second.LaunchRevision, State: change.PostgresReplicationStandbyAbsent,
		AccessVolumePresent: retry.Observation.AccessVolumePresent, ObservedAt: secondAt}
	outdated := change.PostgresReplicationStandbyRemoved{
		GrantRevision: first.RemovalGrant.Revision,
		Actor:         actor,
		Observation:   absent,
	}
	if _, err := repo.PrepareInterruptedPostgresReplicationStandbyRemoved(ctx, ref, store.revision, actor, outdated, secondAt); err == nil {
		t.Fatal("superseded removal grant accepted the verified absence")
	}
	current := outdated
	current.GrantRevision = second.RemovalGrant.Revision
	prepared, err := repo.PrepareInterruptedPostgresReplicationStandbyRemoved(
		ctx,
		ref,
		store.revision,
		actor,
		current,
		secondAt,
	)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := repo.CommitInterruptedPostgresReplicationStandbyCheckpoint(ctx, ref, actor, prepared.Change, nil, current.GrantRevision, 0); err != nil {
		t.Fatal(err)
	}
	markFixtureFirstVersion(store, postgresReplicationStandbyRemovedKey(ref.WorkID))
	settled, err := repo.ReadInterruptedPostgresReplicationStandbyRemoval(ctx, ref, store.revision, actor, secondAt)
	if err != nil || settled.RemovedRevision == 0 || settled.Removed.GrantRevision != current.GrantRevision {
		t.Fatalf("positive absence did not settle the active removal round: %v", err)
	}
}

func verifyInterruptedStandbyRemovalRetryRound(t *testing.T, store *mvccStore, repo *Repository, ref AttemptRef,
	retry change.PostgresReplicationStandbyRemovalRetry, at time.Time,
) InterruptedPostgresReplicationStandbyRemoval {
	t.Helper()
	ctx := t.Context()
	actor, prior := retry.Actor, retry.PriorGrantRevision
	prepared, err := repo.PrepareInterruptedPostgresReplicationStandbyRemovalRetry(
		ctx,
		ref,
		store.revision,
		actor,
		retry,
		at,
	)
	if err != nil || prepared.Grant.Replay || len(prepared.Change.Mutations) != 2 ||
		prepared.Grant.PriorGrantRevision != prior {
		t.Fatalf("expected one atomic standby removal retry, got %v", err)
	}
	next, err := repo.CommitInterruptedPostgresReplicationStandbyCheckpoint(
		ctx,
		ref,
		actor,
		prepared.Change,
		nil,
		prior,
		0,
	)
	if err != nil {
		t.Fatal(err)
	}
	markFixtureFirstVersion(store, postgresReplicationStandbyRemovalRetryKey(ref.WorkID, prior))
	replayed, err := repo.PrepareInterruptedPostgresReplicationStandbyRemovalRetry(
		ctx,
		ref,
		store.revision,
		actor,
		retry,
		at,
	)
	if err != nil || !replayed.Grant.Replay || replayed.ReplayRevision != next || len(replayed.Change.Mutations) != 0 {
		t.Fatalf("exact standby retry did not replay the committed child without dispatch: %v", err)
	}
	if _, err := repo.CommitInterruptedPostgresReplicationStandbyCheckpoint(ctx, ref, actor, replayed.Change, nil, prior, next); err != nil {
		t.Fatal(err)
	}
	result, err := repo.ReadInterruptedPostgresReplicationStandbyRemoval(ctx, ref, store.revision, actor, at)
	if err != nil || result.RemovalGrant.Revision != next || !result.RemovalGrant.Observation.Equal(retry.Observation) {
		t.Fatalf("standby retry head did not identify exact fresh custody: %v", err)
	}
	return result
}
