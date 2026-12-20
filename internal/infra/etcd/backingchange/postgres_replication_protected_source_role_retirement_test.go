package backingchange

import (
	"maps"
	"testing"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
)

func verifyInterruptedPostgresReplicationProtectedSourceRoleRetirement(
	t *testing.T,
	source *mvccStore,
	ref AttemptRef,
	actor workexecution.Identity,
	reloadedRevision int64,
	at time.Time,
) {
	t.Helper()
	ctx := t.Context()
	store := &mvccStore{records: maps.Clone(source.records), revision: source.revision}
	repository, err := NewRepository(store)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := repository.PrepareInterruptedPostgresReplicationProtectedSourceRoleRetirement(
		ctx, ref, store.revision, actor, reloadedRevision-1, at); err == nil {
		t.Fatal("role retirement accepted another reload receipt")
	}
	prepare := func() PreparedInterruptedPostgresReplicationProtectedSourceRoleRetirement {
		t.Helper()
		result, err := repository.PrepareInterruptedPostgresReplicationProtectedSourceRoleRetirement(
			ctx, ref, store.revision, actor, reloadedRevision, at)
		if err != nil {
			t.Fatal(err)
		}
		return result
	}
	first, competing := prepare(), prepare()
	grantRevision := store.commit(t, first.Change)
	markFixtureFirstVersion(store, postgresReplicationProtectedSourceRoleRetirementKey(ref.WorkID))
	if result, err := store.Transact(ctx, competing.Change.Conditions, competing.Change.Mutations); err != nil ||
		result.Succeeded {
		t.Fatalf("concurrent caller duplicated the role retirement authority: %v", err)
	}
	scope, err := repository.ReadInterruptedPostgresReplicationProtectedSourceRoleRetirement(
		ctx,
		ref,
		store.revision,
		actor,
		at,
	)
	if err != nil || scope.RoleRetirement.Revision != grantRevision || scope.RoleRetirementEvidence != first.Evidence ||
		scope.RoleRetirement.Reloaded != scope.Reloaded || scope.RoleRetirement.ReloadedEvidence != scope.ReloadedEvidence {
		t.Fatalf("role retirement failed to bind the exact verified reload: %v", err)
	}
	if replay := prepare(); !replay.Grant.Replay || replay.ReplayRevision != grantRevision ||
		len(replay.Change.Mutations) != 0 || replay.Evidence != first.Evidence {
		t.Fatal("role retirement replay granted another DROP")
	}
	report := func(actor workexecution.Identity, observedAt time.Time) change.PostgresReplicationProtectedSourceRoleRetired {
		observed := scope.Reloaded.Observation
		retired := change.PostgresReplicationProtectedSourceRoleRetired{
			GrantRevision: grantRevision, Actor: actor, PriorRoleOID: observed.RoleOID, Observation: observed,
		}
		retired.Observation.RoleOID, retired.Observation.RoleMarked, retired.Observation.RoleRestricted = 0, false, false
		retired.Observation.ObservedAt = observedAt
		return retired
	}
	freshAt := at.Add(time.Second)
	if _, err := repository.PrepareInterruptedPostgresReplicationProtectedSourceRoleRetired(
		ctx, ref, store.revision, actor, report(actor, freshAt), freshAt); err != nil {
		t.Fatalf("the admitted Agent could not report its fresh role retirement: %v", err)
	}
	actor.AgentID, actor.Generation = ids.New(ids.KindAgent), actor.Generation+1
	installPostgresReplicationInterruptionReplacement(t, store, actor)
	if _, err := repository.ReadInterruptedPostgresReplicationProtectedSourceRoleRetirement(
		ctx, ref, store.revision, actor, first.Grant.ExpiresAt.Add(-time.Second)); err == nil {
		t.Fatal("another replacement opened role retirement while the old grant was live")
	}
	at = first.Grant.ExpiresAt.Add(time.Second)
	verifyInterruptedPostgresReplicationProtectedSourceRoleRetirementRetry(t, store, ref, actor, at)
	replay := prepare()
	if replay.ReplayRevision != grantRevision || !replay.Grant.Replay || len(replay.Change.Mutations) != 0 {
		t.Fatal("replacement Agent acquired another DROP after the original window")
	}
	retired := report(actor, at)
	bad := retired
	bad.PriorRoleOID++
	if _, err := repository.PrepareInterruptedPostgresReplicationProtectedSourceRoleRetired(
		ctx, ref, store.revision, actor, bad, at); err == nil {
		t.Fatal("role retirement receipt accepted the wrong original OID")
	}
	bad = retired
	bad.Observation.RoleOID, bad.Observation.RoleMarked, bad.Observation.RoleRestricted = 100, true, true
	if _, err := repository.PrepareInterruptedPostgresReplicationProtectedSourceRoleRetired(
		ctx, ref, store.revision, actor, bad, at); err == nil {
		t.Fatal("role retirement receipt accepted a still-present role")
	}
	prepared, err := repository.PrepareInterruptedPostgresReplicationProtectedSourceRoleRetired(
		ctx,
		ref,
		store.revision,
		actor,
		retired,
		at,
	)
	if err != nil || len(prepared.Change.Mutations) != 1 ||
		prepared.Change.Mutations[0].Key != postgresReplicationProtectedSourceRoleRetiredKey(ref.WorkID) {
		t.Fatalf("role-only retirement changed other records: %v", err)
	}
	receiptRevision := store.commit(t, prepared.Change)
	markFixtureFirstVersion(store, postgresReplicationProtectedSourceRoleRetiredKey(ref.WorkID))
	receipt, err := repository.PrepareInterruptedPostgresReplicationProtectedSourceRoleRetired(
		ctx, ref, store.revision, actor, retired, at.Add(time.Hour))
	if err != nil || receipt.ReplayRevision != receiptRevision || len(receipt.Change.Mutations) != 0 ||
		receipt.Evidence != prepared.Evidence {
		t.Fatalf("retirement acknowledgment did not replay immutably: %v", err)
	}
	if _, err := repository.ReadInterruptedPostgresReplicationSeed(ctx, ref, store.revision, actor, at); err == nil {
		t.Fatal("role-only retirement unlocked preceding Seed cleanup")
	}
	loaded, err := repository.load(ctx, ref, store.revision)
	if err != nil || !loaded.view.ActiveAttempt || loaded.view.Attempt.Attempt.FinishedAt != nil {
		t.Fatalf("role-only retirement released Work: %v", err)
	}
	verifyInterruptedPostgresReplicationProtectedSourceTLSRetirement(t, store, ref, actor, receiptRevision, at)
}
