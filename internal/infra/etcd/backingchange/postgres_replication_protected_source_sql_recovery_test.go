package backingchange

import (
	"testing"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
)

func verifyInterruptedPostgresReplicationProtectedSourceSQL(
	t *testing.T, store *mvccStore, ref AttemptRef, actor workexecution.Identity, at time.Time,
) {
	t.Helper()
	ctx := t.Context()
	repository, err := NewRepository(store)
	if err != nil {
		t.Fatal(err)
	}
	scope, err := repository.ReadInterruptedPostgresReplicationProtectedSourceSQL(ctx, ref, store.revision, actor, at)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := repository.ReadInterruptedPostgresReplicationProtectedSourceReload(ctx, ref, store.revision, actor, at); err == nil {
		t.Fatal("reload admitted without a committed SQL observation")
	}
	observed := change.PostgresReplicationSourceSQLRecoveryObservation{
		InstallRevision: scope.Install.Revision, Source: scope.Receipt.Source, Role: scope.Receipt.Intent.Slot,
		ConfigLoadedAt: at, ObservedAt: at, BaselineTLS: true, DiskHBAParseOK: true,
	}
	if scope.SourceReceiptRevision > 0 {
		observed.Source = scope.SourceReceipt.Source
		observed.ProtectedTLS, observed.BaselineTLS = true, false
		observed.RoleOID, observed.RoleMarked, observed.RoleRestricted = 42, true, true
	}
	bad := observed
	bad.Source.Timeline++
	if _, err := repository.PrepareInterruptedPostgresReplicationProtectedSourceSQLObservation(
		ctx, ref, store.revision, actor, bad, at); err == nil {
		t.Fatal("another PostgreSQL timeline satisfied the SQL observation")
	}
	observation, err := repository.PrepareInterruptedPostgresReplicationProtectedSourceSQLObservation(
		ctx, ref, store.revision, actor, observed, at)
	if err != nil || len(observation.Change.Mutations) != 1 {
		t.Fatalf("SQL observation failed: %v", err)
	}
	observationRevision := store.commit(t, observation.Change)
	markFixtureFirstVersion(store, postgresReplicationProtectedSourceSQLObservationKey(ref.WorkID, actor))
	at = at.Add(time.Hour)
	prepare := func() PreparedInterruptedPostgresReplicationProtectedSourceReload {
		t.Helper()
		result, err := repository.PrepareInterruptedPostgresReplicationProtectedSourceReload(
			ctx, ref, store.revision, actor, observationRevision, at)
		if err != nil {
			t.Fatal(err)
		}
		return result
	}
	grant, racing := prepare(), prepare()
	grantRevision := store.commit(t, grant.Change)
	markFixtureFirstVersion(store, postgresReplicationProtectedSourceReloadKey(ref.WorkID))
	if result, err := store.Transact(ctx, racing.Change.Conditions, racing.Change.Mutations); err != nil ||
		result.Succeeded {
		t.Fatalf("two reloads acquired authorization: %v", err)
	}
	replayed := prepare()
	if replayed.ReplayRevision != grantRevision || !replayed.Grant.Replay || replayed.Evidence != grant.Evidence ||
		len(replayed.Change.Mutations) != 0 {
		t.Fatal("replaying the grant authorized a new reload")
	}
	replacement := actor
	replacement.AgentID, replacement.Generation = ids.New(ids.KindAgent), actor.Generation+1
	installPostgresReplicationInterruptionReplacement(t, store, replacement)
	if _, err := repository.ReadInterruptedPostgresReplicationProtectedSourceReload(
		ctx, ref, store.revision, replacement, grant.Grant.ExpiresAt.Add(-time.Second)); err == nil {
		t.Fatal("a replacement recovered reload before the original grant expired")
	}
	at = grant.Grant.ExpiresAt.Add(time.Second)
	reloadedScope, err := repository.ReadInterruptedPostgresReplicationProtectedSourceReload(
		ctx,
		ref,
		store.revision,
		replacement,
		at,
	)
	if err != nil || reloadedScope.Reload.ObservationEvidence != observation.Evidence ||
		reloadedScope.Reload.Revision != grantRevision || !reloadedScope.Reload.Replay {
		t.Fatalf("a later executor lost the exact observation and one-time grant: %v", err)
	}
	verifyInterruptedPostgresReplicationProtectedSourceReloadRetry(t, store, ref, replacement, at)
	observed.ObservedAt = at
	observed.ConfigLoadedAt = grant.Grant.AdmittedAt.Add(time.Second)
	observed.ProtectedTLS, observed.BaselineTLS = false, true
	if _, err := repository.PrepareInterruptedPostgresReplicationProtectedSourceSQLObservation(
		ctx, ref, store.revision, replacement, observed, at); err == nil {
		t.Fatal("a replacement observation raced a durable reload grant")
	}
	reloaded := change.PostgresReplicationProtectedSourceReloaded{
		GrantRevision: grantRevision, Actor: replacement, Observation: observed,
	}
	badReceipt := reloaded
	badReceipt.Observation.RoleOID++
	if _, err := repository.PrepareInterruptedPostgresReplicationProtectedSourceReloaded(
		ctx, ref, store.revision, replacement, badReceipt, at); err == nil {
		t.Fatal("a different PostgreSQL role satisfied reload proof")
	}
	result, err := repository.PrepareInterruptedPostgresReplicationProtectedSourceReloaded(
		ctx, ref, store.revision, replacement, reloaded, at)
	if err != nil || len(result.Change.Mutations) != 1 ||
		result.Change.Mutations[0].Key != postgresReplicationProtectedSourceReloadedKey(ref.WorkID) {
		t.Fatalf("loaded baseline receipt failed or claimed unrelated effects: %v", err)
	}
	receiptRevision := store.commit(t, result.Change)
	markFixtureFirstVersion(store, postgresReplicationProtectedSourceReloadedKey(ref.WorkID))
	receipt, err := repository.PrepareInterruptedPostgresReplicationProtectedSourceReloaded(
		ctx, ref, store.revision, replacement, reloaded, at.Add(time.Hour))
	if err != nil || receipt.ReplayRevision != receiptRevision || receipt.Evidence != result.Evidence ||
		len(receipt.Change.Mutations) != 0 {
		t.Fatalf("stored source reload receipt failed exact replay: %v", err)
	}
	if _, err := repository.ReadInterruptedPostgresReplicationSeed(ctx, ref, store.revision, replacement, at); err == nil {
		t.Fatal("verified reload unlocked Seed cleanup")
	}
	loaded, err := repository.load(ctx, ref, store.revision)
	if err != nil || loaded.view.Attempt.Attempt.FinishedAt != nil || !loaded.view.ActiveAttempt {
		t.Fatalf("verified reload released Work: %v", err)
	}
	verifyInterruptedPostgresReplicationProtectedSourceRoleRetirement(t, store, ref, replacement, receiptRevision, at)
}
