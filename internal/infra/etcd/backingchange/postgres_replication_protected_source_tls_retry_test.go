package backingchange

import (
	"maps"
	"strings"
	"testing"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

func verifyInterruptedPostgresReplicationProtectedSourceTLSRetirementRetry(
	t *testing.T, source *mvccStore, ref AttemptRef, actor workexecution.Identity, at time.Time,
) {
	t.Helper()
	ctx := t.Context()
	store := &mvccStore{records: maps.Clone(source.records), revision: source.revision}
	repository, err := NewRepository(store)
	if err != nil {
		t.Fatal(err)
	}
	for round := range 3 {
		scope, err := repository.ReadInterruptedPostgresReplicationProtectedSourceTLSRetirementRecovery(
			ctx, ref, store.revision, actor, at)
		if err != nil {
			t.Fatalf("TLS retry round %d did not reopen: %v", round, err)
		}
		prior := scope.TLSRetirement
		if prior.Retry != nil && prior.Retry.PreviousGrantRevision >= prior.Revision ||
			round >= 1 && prior.Retry == nil {
			t.Fatal("retry history lost its latest predecessor")
		}
		proof := change.PostgresReplicationProtectedSourceTLSRetirementRetryObservation{
			PreviousGrantRevision: prior.Revision, Actor: actor, Files: scope.Undo.Observation.Files,
			JournalInventorySHA256: strings.Repeat("a", 64), Observation: scope.RoleRetired.Observation,
		}
		proof.Files.State = change.PostgresReplicationSourceStaged
		proof.Observation.ObservedAt, proof.Observation.Source.FlushLSN = at, "FF/FF"
		observe := func(proof change.PostgresReplicationProtectedSourceTLSRetirementRetryObservation) (PreparedInterruptedPostgresReplicationProtectedSourceTLSRetirementRecoveryObservation, error) {
			return repository.PrepareInterruptedPostgresReplicationProtectedSourceTLSRetirementRecoveryObservation(
				ctx, ref, store.revision, actor, proof, at)
		}
		if !scope.FilesRestored.Journal.Valid() {
			// The forward attempt never staged files. That history only
			// supports positive absence, which the caller verifies separately.
			if _, err := observe(proof); err == nil {
				t.Fatal("an absent original journal authorized another retirement")
			}
			return
		}
		if err := proof.Validate(scope.Forward, scope.Receipt, scope.Install, scope.Reload, scope.RoleRetirement, prior, actor); err != nil {
			t.Fatalf("test fixture does not establish exact unsealed custody: %+v %v", proof.Files, err)
		}
		bad := proof
		bad.Files.Journal.Inode++
		if _, err := observe(bad); err == nil {
			t.Fatal("a replacement journal authorized a retirement retry")
		}
		if prior.Retry != nil {
			bad = proof
			bad.JournalInventorySHA256 = strings.Repeat("b", 64)
			if _, err := observe(bad); err == nil {
				t.Fatal("a changed journal inventory authorized another retirement round")
			}
		}
		observed, err := observe(proof)
		if err != nil || len(observed.Change.Mutations) != 1 {
			t.Fatalf(
				"exact unsealed TLS journal observation failed (round %d, %d guards): %v",
				round,
				len(scope.Conditions),
				err,
			)
		}
		proofRevision := store.commit(t, observed.Change)
		markFixtureFirstVersion(
			store,
			postgresReplicationProtectedSourceTLSRetirementRecoveryObservationKey(ref.WorkID, prior.Revision, actor),
		)
		prepare := func() PreparedInterruptedPostgresReplicationProtectedSourceTLSRetirement {
			t.Helper()
			prepared, err := repository.PrepareInterruptedPostgresReplicationProtectedSourceTLSRetirementRetry(
				ctx, ref, store.revision, actor, prior.Revision, proofRevision, at)
			if err != nil {
				t.Fatalf("TLS retry round %d could not prepare (%d compares): %v", round, len(scope.Conditions), err)
			}
			return prepared
		}
		prepared, racing := prepare(), prepare()
		if prepared.Grant.RetryRevision != proofRevision || prepared.Grant.RetryEvidence != observed.Evidence ||
			prepared.Grant.Retry == nil || *prepared.Grant.Retry != proof || prepared.Grant.Replay {
			t.Fatal("fresh retry lost the exact journal readback")
		}
		positive, err := repository.PrepareInterruptedPostgresReplicationProtectedSourceTLSRetired(
			ctx,
			ref,
			store.revision,
			actor,
			change.PostgresReplicationProtectedSourceTLSRetired{
				GrantRevision: prior.Revision, Actor: actor, Journal: scope.FilesRestored.Journal, Observation: proof.Observation,
			},
			at,
		)
		if err != nil {
			t.Fatal(err)
		}
		confirmed := &mvccStore{records: maps.Clone(store.records), revision: store.revision}
		confirmed.commit(t, positive.Change)
		if out, err := confirmed.Transact(ctx, prepared.Change.Conditions, prepared.Change.Mutations); err != nil ||
			out.Succeeded {
			t.Fatalf("retry escaped a concurrently confirmed retirement: %v", err)
		}
		retryRevision := store.commit(t, prepared.Change)
		markFixtureFirstVersion(
			store,
			postgresReplicationProtectedSourceTLSRetirementRetryKey(ref.WorkID, prior.Revision),
		)
		for _, stale := range []workqueue.Change{racing.Change, positive.Change} {
			if out, err := store.Transact(ctx, stale.Conditions, stale.Mutations); err != nil || out.Succeeded {
				t.Fatalf("stale receipt or grant raced the new retirement round: %v", err)
			}
		}
		if duplicate, err := observe(proof); err != nil || duplicate.ReplayRevision != proofRevision ||
			duplicate.Evidence != observed.Evidence || len(duplicate.Change.Mutations) != 0 {
			t.Fatalf("consumed recovery observation did not replay immutably: %v", err)
		}
		if replay := prepare(); !replay.Grant.Replay || replay.ReplayRevision != retryRevision ||
			len(replay.Change.Mutations) != 0 {
			t.Fatal("retry ACK replay granted another journal retirement")
		}
		actor.AgentID, actor.Generation = ids.New(ids.KindAgent), actor.Generation+1
		installPostgresReplicationInterruptionReplacement(t, store, actor)
		if _, err := repository.ReadInterruptedPostgresReplicationProtectedSourceTLSRetirementRecovery(
			ctx, ref, store.revision, actor, prepared.Grant.ExpiresAt.Add(-time.Millisecond)); err == nil {
			t.Fatal("another Agent overlapped a live TLS retry grant")
		}
		at = prepared.Grant.ExpiresAt.Add(time.Second)
	}
	scope, err := repository.ReadInterruptedPostgresReplicationProtectedSourceTLSRetirementRecovery(
		ctx,
		ref,
		store.revision,
		actor,
		at,
	)
	if err != nil || scope.TLSRetirement.Retry == nil {
		t.Fatalf("latest interrupted grant could not reopen: %v", err)
	}
	retired := change.PostgresReplicationProtectedSourceTLSRetired{GrantRevision: scope.TLSRetirement.Revision,
		Actor: actor, Journal: scope.FilesRestored.Journal, Observation: scope.TLSRetirement.Retry.Observation}
	retired.Observation.ObservedAt = at
	stale := retired
	stale.Observation.Source.FlushLSN = scope.RoleRetired.Observation.Source.FlushLSN
	if _, err := repository.PrepareInterruptedPostgresReplicationProtectedSourceTLSRetired(ctx, ref, store.revision, actor, stale, at); err == nil {
		t.Fatal("verified retirement accepted WAL older than the active retry proof")
	}
	prepared, err := repository.PrepareInterruptedPostgresReplicationProtectedSourceTLSRetired(
		ctx,
		ref,
		store.revision,
		actor,
		retired,
		at,
	)
	if err != nil || len(prepared.Change.Mutations) != 1 {
		t.Fatalf("latest grant could not seal a verified retirement: %v", err)
	}
	receiptRevision := store.commit(t, prepared.Change)
	markFixtureFirstVersion(store, postgresReplicationProtectedSourceTLSRetiredKey(ref.WorkID))
	if _, err := repository.ReadInterruptedPostgresReplicationProtectedSourceTLSRetirementRecovery(ctx, ref, store.revision, actor, at); err == nil {
		t.Fatal("completed TLS retirement reopened retry authority")
	}
	seed, err := repository.ReadInterruptedPostgresReplicationSeed(ctx, ref, store.revision, actor, at)
	if err != nil || seed.LaunchRevision != scope.LaunchRevision ||
		seed.SeedReceiptRevision != scope.SeedReceiptRevision {
		t.Fatalf("verified TLS retirement did not reopen exact Seed cleanup: %v", err)
	}
	confirmedScope, err := repository.ReadInterruptedPostgresReplicationProtectedSourceTLSRetirement(
		ctx,
		ref,
		store.revision,
		actor,
		at,
	)
	if err != nil || confirmedScope.TLSRetiredRevision != receiptRevision ||
		confirmedScope.TLSRetiredEvidence != prepared.Evidence {
		t.Fatalf("verified immutable retirement history was lost: %v", err)
	}
}
