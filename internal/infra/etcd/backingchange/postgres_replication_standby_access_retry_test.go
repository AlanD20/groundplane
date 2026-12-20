package backingchange

import (
	"maps"
	"strings"
	"testing"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
)

func verifyInterruptedStandbyAccessRetry(
	t *testing.T,
	original *mvccStore,
	ref AttemptRef,
	actor workexecution.Identity,
	at time.Time,
) {
	t.Helper()
	ctx := t.Context()
	store := &mvccStore{records: maps.Clone(original.records), revision: original.revision}
	repo, err := NewRepository(&protectedPostgresCleanupStore{mvccStore: store})
	if err != nil {
		t.Fatal(err)
	}
	for round := range 3 {
		scope, err := repo.ReadInterruptedPostgresReplicationStandbyAccessRetirement(
			ctx,
			ref,
			store.revision,
			actor,
			at,
		)
		if err != nil {
			t.Fatalf("access retirement round %d did not reopen: %v", round, err)
		}
		active := scope.AccessRetirement
		placement := scope.Create.Preflight.Placement
		observation := change.PostgresReplicationStandbyAccessRetirementRetryObservation{
			PreviousGrantRevision: active.Revision, Actor: actor, AccessVolume: placement.AccessVolume,
			AccessStorage: placement.AccessStorage, InventorySHA256: strings.Repeat("a", 64), ObservedAt: at,
			VolumePresent: active.Removed.Observation.AccessVolumePresent,
		}
		prepare := func(proof change.PostgresReplicationStandbyAccessRetirementRetryObservation) (PreparedInterruptedPostgresReplicationStandbyAccessRetirement, error) {
			return repo.PrepareInterruptedPostgresReplicationStandbyAccessRetirementRetry(
				ctx,
				ref,
				store.revision,
				actor,
				active.Revision,
				proof,
				at,
			)
		}
		bad := observation
		bad.AccessStorage.Inode++
		if _, err := prepare(bad); err == nil {
			t.Fatal("an unrelated access directory authorized retry")
		}
		if round > 0 {
			bad = observation
			bad.InventorySHA256 = strings.Repeat("b", 64)
			if _, err := prepare(bad); err == nil {
				t.Fatal("a changed access inventory authorized retry")
			}
		}
		prepared, err := prepare(observation)
		if err != nil || len(prepared.Change.Mutations) != 2 || prepared.Grant.Replay || prepared.Grant.Retry == nil ||
			*prepared.Grant.Retry != observation {
			t.Fatalf("exact expired access custody was not prepared: %v", err)
		}
		retired := change.PostgresReplicationStandbyAccessRetired{GrantRevision: active.Revision, Actor: actor,
			AccessVolume: placement.AccessVolume, AccessStorage: placement.AccessStorage, ObservedAt: at}
		positive, err := repo.PrepareInterruptedPostgresReplicationStandbyAccessRetired(
			ctx,
			ref,
			store.revision,
			actor,
			retired,
			at,
		)
		if err != nil {
			t.Fatalf("access retry could not prepare positive readback for race check, round %d: %v", round, err)
		}
		positiveFirst := &mvccStore{records: maps.Clone(store.records), revision: store.revision}
		positiveFirst.commit(t, positive.Change)
		if result, err := positiveFirst.Transact(ctx, prepared.Change.Conditions, prepared.Change.Mutations); err != nil ||
			result.Succeeded {
			t.Fatalf("retry raced a competing verified absence: %v", err)
		}
		committed, err := repo.CommitInterruptedPostgresReplicationStandbyCheckpoint(
			ctx,
			ref,
			actor,
			prepared.Change,
			nil,
			active.Revision,
			0,
		)
		if err != nil || committed <= active.Revision {
			t.Fatalf("retry authority and its observed custody did not commit together: %v", err)
		}
		markFixtureFirstVersion(store, postgresReplicationStandbyAccessRetirementRetryKey(ref.WorkID, active.Revision))
		if replay, err := prepare(observation); err != nil || replay.ReplayRevision != committed ||
			!replay.Grant.Replay ||
			replay.Grant.RetryRevision != committed ||
			replay.Grant.RetryEvidence != prepared.Evidence ||
			len(replay.Change.Mutations) != 0 {
			t.Fatalf("consumed retry proof did not reopen read-only: %v", err)
		}
		actor.AgentID, actor.Generation = ids.New(ids.KindAgent), actor.Generation+1
		installPostgresReplicationInterruptionReplacement(t, store, actor)
		at = prepared.Grant.ExpiresAt.Add(time.Second)
	}
	scope, err := repo.ReadInterruptedPostgresReplicationStandbyAccessRetirement(ctx, ref, store.revision, actor, at)
	if err != nil || scope.AccessRetirement.Retry == nil ||
		scope.AccessRetirement.Revision <= scope.AccessRetryPrior.Revision {
		t.Fatalf("latest access retry did not retain its exact predecessor: %v", err)
	}
	placement := scope.Create.Preflight.Placement
	retired := change.PostgresReplicationStandbyAccessRetired{
		GrantRevision: scope.AccessRetirement.Revision,
		Actor:         actor,
		AccessVolume:  placement.AccessVolume,
		AccessStorage: placement.AccessStorage,
		ObservedAt:    at,
	}
	verifyStandbyAccessRetryReceipt(t, repo, store, ref, retired, at)
}

func verifyStandbyAccessRetryReceipt(t *testing.T, repo *Repository, store *mvccStore, ref AttemptRef,
	retired change.PostgresReplicationStandbyAccessRetired, at time.Time,
) {
	t.Helper()
	ctx := t.Context()
	prepared, err := repo.PrepareInterruptedPostgresReplicationStandbyAccessRetired(
		ctx,
		ref,
		store.revision,
		retired.Actor,
		retired,
		at,
	)
	if err != nil {
		t.Fatalf("latest access retry did not accept verified absence: %v", err)
	}
	committed, err := repo.CommitInterruptedPostgresReplicationStandbyCheckpoint(
		ctx,
		ref,
		retired.Actor,
		prepared.Change,
		nil,
		retired.GrantRevision,
		0,
	)
	if err != nil {
		t.Fatalf("latest access retry did not seal verified absence: %v", err)
	}
	markFixtureFirstVersion(store, postgresReplicationStandbyAccessRetiredKey(ref.WorkID))
	scope, err := repo.ReadInterruptedPostgresReplicationStandbyAccessRetirement(
		ctx,
		ref,
		store.revision,
		retired.Actor,
		at,
	)
	if err != nil || scope.AccessRetiredRevision != committed || scope.AccessRetiredEvidence != prepared.Evidence {
		t.Fatalf("reopened retry lost its durable absence: %v", err)
	}
}
