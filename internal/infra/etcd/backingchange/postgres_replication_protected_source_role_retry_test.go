package backingchange

import (
	"maps"
	"testing"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
)

func verifyInterruptedPostgresReplicationProtectedSourceRoleRetirementRetry(
	t *testing.T, source *mvccStore, ref AttemptRef, actor workexecution.Identity, at time.Time,
) {
	t.Helper()
	ctx := t.Context()
	store := &mvccStore{records: maps.Clone(source.records), revision: source.revision}
	repository, err := NewRepository(store)
	if err != nil {
		t.Fatal(err)
	}
	for range 2 {
		scope, err := repository.ReadInterruptedPostgresReplicationProtectedSourceRoleRetirementRecovery(
			ctx,
			ref,
			store.revision,
			actor,
			at,
		)
		if err != nil {
			t.Fatal(err)
		}
		prior := scope.RoleRetirement
		proof := change.PostgresReplicationProtectedSourceRoleRetirementRecoveryObservation{
			GrantRevision: prior.Revision, Observation: prior.Reloaded.Observation,
		}
		proof.Observation.ObservedAt, proof.Observation.Source.FlushLSN = at, "FF/FF"
		observe := func(proof change.PostgresReplicationProtectedSourceRoleRetirementRecoveryObservation) (PreparedInterruptedPostgresReplicationProtectedSourceRoleRetirementRecoveryObservation, error) {
			t.Helper()
			return repository.PrepareInterruptedPostgresReplicationProtectedSourceRoleRetirementRecoveryObservation(
				ctx,
				ref,
				store.revision,
				actor,
				proof,
				at,
			)
		}
		if proof.Observation.RoleOID == 0 {
			if _, err := observe(proof); err == nil {
				t.Fatal("known absent role authorized another DROP")
			}
			return
		}
		bad := proof
		bad.Observation.RoleOID++
		if _, err := observe(bad); err == nil {
			t.Fatal("replaced role authorized another DROP")
		}
		observed, err := observe(proof)
		if err != nil || len(observed.Change.Mutations) != 1 {
			t.Fatalf("exact role readback failed: %v", err)
		}
		proofRevision := store.commit(t, observed.Change)
		markFixtureFirstVersion(
			store,
			postgresReplicationProtectedSourceRoleRetirementRecoveryObservationKey(ref.WorkID, prior.Revision, actor),
		)
		prepare := func() PreparedInterruptedPostgresReplicationProtectedSourceRoleRetirement {
			t.Helper()
			prepared, err := repository.PrepareInterruptedPostgresReplicationProtectedSourceRoleRetirementRetry(
				ctx, ref, store.revision, actor, prior.Revision, proofRevision, at)
			if err != nil {
				t.Fatal(err)
			}
			return prepared
		}
		prepared, racing := prepare(), prepare()
		if prepared.Grant.RecoveryRevision != proofRevision || prepared.Grant.RecoveryEvidence != observed.Evidence ||
			prepared.Grant.RecoveryObservation != proof || prepared.Grant.Replay {
			t.Fatal("fresh retirement retry lost the exact source observation")
		}
		absence := change.PostgresReplicationProtectedSourceRoleRetired{
			GrantRevision: prior.Revision, Actor: actor, PriorRoleOID: proof.Observation.RoleOID, Observation: proof.Observation,
		}
		absence.Observation.RoleOID, absence.Observation.RoleMarked, absence.Observation.RoleRestricted = 0, false, false
		positive, err := repository.PrepareInterruptedPostgresReplicationProtectedSourceRoleRetired(
			ctx,
			ref,
			store.revision,
			actor,
			absence,
			at,
		)
		if err != nil {
			t.Fatal(err)
		}
		positiveFirst := &mvccStore{records: maps.Clone(store.records), revision: store.revision}
		positiveFirst.commit(t, positive.Change)
		if out, err := positiveFirst.Transact(ctx, prepared.Change.Conditions, prepared.Change.Mutations); err != nil ||
			out.Succeeded {
			t.Fatalf("retry escaped a concurrently confirmed absence: %v", err)
		}
		retryRevision := store.commit(t, prepared.Change)
		markFixtureFirstVersion(
			store,
			postgresReplicationProtectedSourceRoleRetirementRetryKey(ref.WorkID, prior.Revision),
		)
		for _, action := range []PreparedInterruptedPostgresReplicationProtectedSourceRoleRetirement{racing, {Change: positive.Change}} {
			if out, err := store.Transact(ctx, action.Change.Conditions, action.Change.Mutations); err != nil ||
				out.Succeeded {
				t.Fatalf("old absence or concurrent retry raced the new round: %v", err)
			}
		}
		if duplicate, err := observe(proof); err != nil || duplicate.ReplayRevision != proofRevision ||
			duplicate.Evidence != observed.Evidence || len(duplicate.Change.Mutations) != 0 {
			t.Fatalf("exact consumed recovery observation failed read-only replay: %v", err)
		}
		if replay := prepare(); !replay.Grant.Replay || replay.ReplayRevision != retryRevision ||
			len(replay.Change.Mutations) != 0 {
			t.Fatal("exact retry replay granted another DROP")
		}
		actor.AgentID, actor.Generation = ids.New(ids.KindAgent), actor.Generation+1
		installPostgresReplicationInterruptionReplacement(t, store, actor)
		if _, err := repository.ReadInterruptedPostgresReplicationProtectedSourceRoleRetirementRecovery(
			ctx, ref, store.revision, actor, prepared.Grant.ExpiresAt.Add(-time.Millisecond)); err == nil {
			t.Fatal("replacement overlapped a live DROP grant")
		}
		at = prepared.Grant.ExpiresAt.Add(time.Second)
	}
	scope, err := repository.ReadInterruptedPostgresReplicationProtectedSourceRoleRetirement(
		ctx,
		ref,
		store.revision,
		actor,
		at,
	)
	if err != nil {
		t.Fatal(err)
	}
	proof := scope.RoleRetirement.RecoveryObservation
	retired := change.PostgresReplicationProtectedSourceRoleRetired{
		GrantRevision: scope.RoleRetirement.Revision, Actor: actor, PriorRoleOID: proof.Observation.RoleOID, Observation: proof.Observation,
	}
	retired.Observation.ObservedAt = at
	retired.Observation.RoleOID, retired.Observation.RoleMarked, retired.Observation.RoleRestricted = 0, false, false
	bad := retired
	bad.Observation.Source.FlushLSN = scope.Reloaded.Observation.Source.FlushLSN
	if _, err := repository.PrepareInterruptedPostgresReplicationProtectedSourceRoleRetired(ctx, ref, store.revision, actor, bad, at); err == nil {
		t.Fatal("role absence accepted WAL older than the retry proof")
	}
	settled, err := repository.PrepareInterruptedPostgresReplicationProtectedSourceRoleRetired(
		ctx,
		ref,
		store.revision,
		actor,
		retired,
		at,
	)
	if err != nil || len(settled.Change.Mutations) != 1 {
		t.Fatalf("latest role retirement could not settle with read-only absence: %v", err)
	}
	store.commit(t, settled.Change)
	markFixtureFirstVersion(store, postgresReplicationProtectedSourceRoleRetiredKey(ref.WorkID))
	if _, err := repository.ReadInterruptedPostgresReplicationProtectedSourceRoleRetirementRecovery(ctx, ref, store.revision, actor, at); err == nil {
		t.Fatal("a completed receipt allowed another role retirement round")
	}
}
