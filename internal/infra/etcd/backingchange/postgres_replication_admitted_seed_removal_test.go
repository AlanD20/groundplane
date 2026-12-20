package backingchange

import (
	"maps"
	"testing"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

func verifyAdmittedSeedRemovalFromObservation(t *testing.T, original *mvccStore, ref AttemptRef,
	seed InterruptedPostgresReplicationSeed, now time.Time,
) {
	t.Helper()
	actor := seed.Replacement
	states := []change.PostgresReplicationSeedState{
		change.PostgresReplicationSeedAbsent,
		change.PostgresReplicationSeedCreated,
	}
	if seed.SeedReceiptRevision != 0 {
		states = []change.PostgresReplicationSeedState{change.PostgresReplicationSeedExited}
	}
	for _, state := range states {
		t.Run(string(state), func(t *testing.T) {
			ctx := t.Context()
			store := &mvccStore{records: maps.Clone(original.records), revision: original.revision}
			repo, err := NewRepository(store)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := repo.ReadInterruptedPostgresReplicationAdmittedSeedRemoval(ctx, ref, store.revision, actor, now); err == nil {
				t.Fatal("the launch alone opened an admitted Seed removal")
			}
			observed := change.PostgresReplicationSeedObservation{
				LaunchRevision: seed.LaunchRevision,
				State:          state,
				ObservedAt:     now,
			}
			switch state {
			case change.PostgresReplicationSeedCreated:
				observed.CreatedAt = seed.Launch.ObservedAt
			case change.PostgresReplicationSeedExited:
				code := 0
				observed.CreatedAt = seed.Launch.ObservedAt
				observed.StartedAt, observed.FinishedAt, observed.ExitCode = seed.SeedReceipt.StartedAt, seed.SeedReceipt.ObservedAt, &code
			}
			prepared, err := repo.PrepareInterruptedPostgresReplicationSeedObservation(
				ctx,
				ref,
				store.revision,
				actor,
				observed,
				now,
			)
			if err != nil {
				t.Fatal(err)
			}
			custodyRevision := store.commit(t, prepared.Change)
			markFixtureFirstVersion(store, postgresReplicationSeedRecoveryObservationKey(ref.WorkID, actor))
			verifyAdmittedSeedRemoval(t, store, repo, ref, actor, observed, custodyRevision, now)
		})
	}
}

func verifyAdmittedSeedRemoval(
	t *testing.T,
	store *mvccStore,
	repo *Repository,
	ref AttemptRef,
	actor workexecution.Identity,
	observed change.PostgresReplicationSeedObservation,
	custodyRevision int64,
	now time.Time,
) {
	t.Helper()
	ctx := t.Context()
	if _, err := repo.PrepareInterruptedPostgresReplicationAdmittedSeedRemoval(ctx, ref, store.revision, actor, custodyRevision-1, now); err == nil {
		t.Fatal("a different custody revision authorized removal")
	}
	prepared, err := repo.PrepareInterruptedPostgresReplicationAdmittedSeedRemoval(
		ctx,
		ref,
		store.revision,
		actor,
		custodyRevision,
		now,
	)
	if err != nil || len(prepared.Change.Mutations) != 1 || prepared.Grant.Replay ||
		!prepared.Grant.Observation.Equal(observed) ||
		prepared.Change.Mutations[0].Key != postgresReplicationAdmittedSeedRemovalKey(ref.WorkID) {
		t.Fatalf("expected the exact single-use removal grant: %v", err)
	}
	grantRevision := store.commit(t, prepared.Change)
	markFixtureFirstVersion(store, postgresReplicationAdmittedSeedRemovalKey(ref.WorkID))
	if _, err := repo.ReadInterruptedPostgresReplicationSlot(ctx, ref, store.revision, actor, now); err == nil {
		t.Fatal("an unused helper removal grant opened Slot recovery")
	}
	if err := repo.ConfirmGrantReplay(ctx, prepared.Change.Conditions); err == nil {
		t.Fatal("the grant allowed a second admission from the same precommit view")
	}
	replay, err := repo.PrepareInterruptedPostgresReplicationAdmittedSeedRemoval(
		ctx,
		ref,
		store.revision,
		actor,
		custodyRevision,
		now,
	)
	if err != nil || !replay.Grant.Replay || replay.ReplayRevision != grantRevision ||
		replay.GrantEvidence != prepared.GrantEvidence ||
		len(replay.Change.Mutations) != 0 {
		t.Fatalf("original removal did not reopen for readback only: %v", err)
	}
	next := actor
	next.Generation++
	installPostgresReplicationInterruptionReplacement(t, store, next)
	if _, err := repo.ReadInterruptedPostgresReplicationAdmittedSeedRemoval(ctx, ref, store.revision, next, now); err == nil {
		t.Fatal("a replacement opened removal before the old dispatch window expired")
	}
	expired := replay.Grant.ExpiresAt
	prior, err := repo.PrepareInterruptedPostgresReplicationAdmittedSeedRemoval(
		ctx,
		ref,
		store.revision,
		next,
		custodyRevision,
		expired,
	)
	if err != nil || !prior.Grant.Replay || prior.Grant.Actor != actor || len(prior.Change.Mutations) != 0 {
		t.Fatalf("replacement did not reopen the exact removal for readback only: %v", err)
	}
	absent := change.PostgresReplicationSeedObservation{
		LaunchRevision: observed.LaunchRevision,
		State:          change.PostgresReplicationSeedAbsent,
		ObservedAt:     expired,
	}
	if _, err := repo.PrepareInterruptedPostgresReplicationSeedObservation(ctx, ref, store.revision, next, absent, expired); err == nil {
		t.Fatal("a fresh observation bypassed the existing removal grant")
	}
	removed := change.PostgresReplicationAdmittedSeedRemoved{
		GrantRevision: grantRevision,
		Actor:         next,
		Observation:   absent,
	}
	wrong := removed
	wrong.Observation.LaunchRevision++
	if _, err := repo.PrepareInterruptedPostgresReplicationAdmittedSeedRemoved(ctx, ref, store.revision, next, wrong, expired); err == nil {
		t.Fatal("an absent helper from another launch satisfied the exact removal grant")
	}
	receipt, err := repo.PrepareInterruptedPostgresReplicationAdmittedSeedRemoved(
		ctx,
		ref,
		store.revision,
		next,
		removed,
		expired,
	)
	if err != nil || len(receipt.Change.Mutations) != 1 ||
		receipt.Change.Mutations[0].Key != postgresReplicationAdmittedSeedRemovedKey(ref.WorkID) {
		t.Fatalf("expected only the immutable positive absence receipt: %v", err)
	}
	removedRevision := store.commit(t, receipt.Change)
	markFixtureFirstVersion(store, postgresReplicationAdmittedSeedRemovedKey(ref.WorkID))
	late := expired.Add(time.Hour)
	accepted, err := repo.PrepareInterruptedPostgresReplicationAdmittedSeedRemoved(
		ctx,
		ref,
		store.revision,
		next,
		removed,
		late,
	)
	if err != nil || accepted.ReplayRevision != removedRevision || accepted.Evidence != receipt.Evidence ||
		len(accepted.Change.Mutations) != 0 {
		t.Fatalf("exact lost removal ACK did not replay: %v", err)
	}
	verifyAdmittedSeedSlotHandoff(t, store, repo, ref, next, removedRevision, receipt.Evidence, late)
}

func verifyAdmittedSeedSlotHandoff(t *testing.T, store *mvccStore, repo *Repository, ref AttemptRef,
	actor workexecution.Identity, removedRevision int64, removedEvidence workexecution.Input, at time.Time,
) {
	t.Helper()
	ctx := t.Context()
	scope, err := repo.ReadInterruptedPostgresReplicationSlot(ctx, ref, store.revision, actor, at)
	if err != nil || !scope.AdmittedSeed || scope.SeedHelperRetiredRevision != removedRevision ||
		scope.SeedHelperRetiredEvidence != removedEvidence {
		t.Fatalf("exact admitted-helper absence did not open Slot custody: %v", err)
	}
	if _, err := repo.PrepareInterruptedPostgresReplicationSeedHelperRetirement(ctx, ref, store.revision, actor, scope.ReceiptRevision, nil, at); err == nil {
		t.Fatal("admitted Seed reopened pre-launch helper removal")
	}
	for _, absent := range []bool{false, true} {
		fork := &mvccStore{records: maps.Clone(store.records), revision: store.revision}
		ledger, err := NewRepository(fork)
		if err != nil {
			t.Fatal(err)
		}
		observed := change.PostgresReplicationSlotRecoveryObservation{
			Intent: scope.Grant.Preflight.Intent, GrantRevision: scope.Grant.Revision, ReceiptRevision: scope.ReceiptRevision,
			Source: scope.Receipt.Source, ObservedAt: at, Absent: absent, Inactive: !absent,
		}
		if !absent {
			observed.RestartLSN, observed.WALStatus = scope.Receipt.RestartLSN, scope.Receipt.WALStatus
		}
		prepared, err := ledger.PrepareInterruptedPostgresReplicationSlotObservation(
			ctx,
			ref,
			fork.revision,
			actor,
			observed,
			at,
		)
		if err != nil || len(prepared.Change.Mutations) != 1 {
			t.Fatalf("admitted helper removal did not permit Slot observation: %v", err)
		}
		raced := &mvccStore{records: maps.Clone(fork.records), revision: fork.revision}
		raced.commit(t, workqueue.Change{Mutations: []keyvalue.Mutation{{Type: keyvalue.MutationPut,
			Key: postgresReplicationAdmittedSeedRemovedKey(ref.WorkID), Value: []byte("superseded removal proof")}}})
		if result, err := raced.Transact(ctx, prepared.Change.Conditions, prepared.Change.Mutations); err != nil ||
			result.Succeeded {
			t.Fatalf("Slot observation raced a changed removal receipt: %v", err)
		}
		if scope.ProtectedSourceTLSRetiredRevision > 0 {
			raced := &mvccStore{records: maps.Clone(fork.records), revision: fork.revision}
			raced.commit(t, workqueue.Change{Mutations: []keyvalue.Mutation{{
				Type: keyvalue.MutationPut, Key: postgresReplicationProtectedSourceTLSRetiredKey(ref.WorkID), Value: []byte("changed TLS receipt"),
			}}})
			if result, err := raced.Transact(ctx, prepared.Change.Conditions, prepared.Change.Mutations); err != nil ||
				result.Succeeded {
				t.Fatalf("Slot observation raced a changed protected source TLS receipt: %v", err)
			}
		}
		observationRevision := fork.commit(t, prepared.Change)
		markFixtureFirstVersion(fork, postgresReplicationSlotRecoveryObservationKey(ref.WorkID))
		reopened, err := ledger.ReadInterruptedPostgresReplicationSlot(ctx, ref, fork.revision, actor, at)
		if err != nil || reopened.ObservationRevision != observationRevision ||
			reopened.SeedHelperRetiredRevision != removedRevision ||
			reopened.ProtectedSourceTLSRetiredRevision != scope.ProtectedSourceTLSRetiredRevision ||
			reopened.ProtectedSourceTLSRetiredEvidence != scope.ProtectedSourceTLSRetiredEvidence {
			t.Fatalf("saved Slot observation lost its admitted-helper predecessor: %v", err)
		}
		verifyInterruptedPostgresReplicationSlotRetirement(t, fork, ref, actor, reopened, at)
	}
}

func verifyAdmittedSeedStageHeld(t *testing.T, store *mvccStore, repo *Repository, ref AttemptRef,
	actor workexecution.Identity, scope InterruptedPostgresReplicationSlot, at time.Time,
) {
	t.Helper()
	ctx := t.Context()
	if !scope.AdmittedSeed || scope.SlotAbsenceRevision == 0 || scope.SlotAbsenceEvidence.Validate() != nil ||
		scope.SeedStageRetiredRevision != 0 || scope.Forward.FinishedAt != nil {
		t.Fatal("Slot absence did not retain the admitted private stage and unfinished Work")
	}
	if _, err := repo.PrepareInterruptedPostgresReplicationSeedStageRetirement(ctx, ref, store.revision, actor, scope.SlotAbsenceRevision, nil, at); err == nil {
		t.Fatal("admitted Seed reopened pre-launch empty stage cleanup")
	}
	if _, err := repo.ReadInterruptedPostgresReplicationBridgeAttach(ctx, ref, store.revision, actor, at); err == nil {
		t.Fatal("Slot absence alone authorized bridge detach")
	}
	verifyAdmittedSeedStageRetirement(t, store, repo, ref, actor, at)
}
