package backingchange

import (
	"maps"
	"slices"
	"testing"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
)

func verifyInterruptedPostgresReplicationProtectedSourceTLSRetirement(
	t *testing.T,
	source *mvccStore,
	ref AttemptRef,
	actor workexecution.Identity,
	roleRetiredRevision int64,
	at time.Time,
) {
	t.Helper()
	ctx := t.Context()
	store := &mvccStore{records: maps.Clone(source.records), revision: source.revision}
	repository, err := NewRepository(store)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := repository.PrepareInterruptedPostgresReplicationProtectedSourceTLSRetirement(
		ctx, ref, store.revision, actor, roleRetiredRevision-1, at); err == nil {
		t.Fatal("TLS retirement accepted another role retirement receipt")
	}
	prepare := func() PreparedInterruptedPostgresReplicationProtectedSourceTLSRetirement {
		t.Helper()
		result, err := repository.PrepareInterruptedPostgresReplicationProtectedSourceTLSRetirement(
			ctx, ref, store.revision, actor, roleRetiredRevision, at)
		if err != nil {
			scope, readErr := repository.ReadInterruptedPostgresReplicationProtectedSourceTLSRetirement(
				ctx,
				ref,
				store.revision,
				actor,
				at,
			)
			t.Fatalf(
				"TLS grant admission failed with %d compares at revision %d (read: %v): %v",
				len(scope.Conditions),
				store.revision,
				readErr,
				err,
			)
		}
		return result
	}
	first, competing := prepare(), prepare()
	grantRevision := store.commit(t, first.Change)
	markFixtureFirstVersion(store, postgresReplicationProtectedSourceTLSRetirementKey(ref.WorkID))
	if result, err := store.Transact(ctx, competing.Change.Conditions, competing.Change.Mutations); err != nil ||
		result.Succeeded {
		t.Fatalf("concurrent caller duplicated the TLS retirement authority: %v", err)
	}
	scope, err := repository.ReadInterruptedPostgresReplicationProtectedSourceTLSRetirement(
		ctx,
		ref,
		store.revision,
		actor,
		at,
	)
	if err != nil || scope.TLSRetirement.Revision != grantRevision || scope.TLSRetirementEvidence != first.Evidence ||
		scope.TLSRetirement.RoleRetired != scope.RoleRetired ||
		scope.TLSRetirement.RoleRetiredEvidence != scope.RoleRetiredEvidence {
		t.Fatalf("TLS retirement failed to bind exact role retirement: %v", err)
	}
	report := func(actor workexecution.Identity, observedAt time.Time) change.PostgresReplicationProtectedSourceTLSRetired {
		observed := scope.RoleRetired.Observation
		observed.ObservedAt = observedAt
		return change.PostgresReplicationProtectedSourceTLSRetired{
			GrantRevision: grantRevision, Actor: actor, Journal: scope.FilesRestored.Journal, Observation: observed,
		}
	}
	freshAt := at.Add(time.Second)
	if _, err := repository.PrepareInterruptedPostgresReplicationProtectedSourceTLSRetired(
		ctx, ref, store.revision, actor, report(actor, freshAt), freshAt); err != nil {
		t.Fatalf("the admitted Agent could not report TLS retirement within the window: %v", err)
	}
	actor.AgentID, actor.Generation = ids.New(ids.KindAgent), actor.Generation+1
	installPostgresReplicationInterruptionReplacement(t, store, actor)
	if _, err := repository.ReadInterruptedPostgresReplicationProtectedSourceTLSRetirement(
		ctx, ref, store.revision, actor, first.Grant.ExpiresAt.Add(-time.Second)); err == nil {
		t.Fatal("another replacement opened TLS retirement while the old grant was live")
	}
	at = first.Grant.ExpiresAt.Add(time.Second)
	verifyInterruptedPostgresReplicationProtectedSourceTLSRetirementRetry(t, store, ref, actor, at)
	replay := prepare()
	if replay.ReplayRevision != grantRevision || !replay.Grant.Replay || len(replay.Change.Mutations) != 0 ||
		replay.Evidence != first.Evidence {
		t.Fatal("replacement Agent acquired a new journal retirement after expiry")
	}
	retired := report(actor, at)
	bad := retired
	bad.Journal.Inode++
	if _, err := repository.PrepareInterruptedPostgresReplicationProtectedSourceTLSRetired(
		ctx, ref, store.revision, actor, bad, at); err == nil {
		t.Fatal("TLS retirement receipt accepted the wrong journal inode")
	}
	bad = retired
	bad.Observation.BaselineTLS, bad.Observation.ProtectedTLS = false, true
	if _, err := repository.PrepareInterruptedPostgresReplicationProtectedSourceTLSRetired(
		ctx, ref, store.revision, actor, bad, at); err == nil {
		t.Fatal("TLS retirement receipt accepted protected TLS in use")
	}
	prepared, err := repository.PrepareInterruptedPostgresReplicationProtectedSourceTLSRetired(
		ctx,
		ref,
		store.revision,
		actor,
		retired,
		at,
	)
	if err != nil || len(prepared.Change.Mutations) != 1 ||
		prepared.Change.Mutations[0].Key != postgresReplicationProtectedSourceTLSRetiredKey(ref.WorkID) {
		t.Fatalf("TLS retirement changed other records: %v", err)
	}
	receiptRevision := store.commit(t, prepared.Change)
	markFixtureFirstVersion(store, postgresReplicationProtectedSourceTLSRetiredKey(ref.WorkID))
	receipt, err := repository.PrepareInterruptedPostgresReplicationProtectedSourceTLSRetired(
		ctx, ref, store.revision, actor, retired, at.Add(time.Hour))
	if err != nil || receipt.ReplayRevision != receiptRevision || len(receipt.Change.Mutations) != 0 ||
		receipt.Evidence != prepared.Evidence {
		t.Fatalf("TLS retirement acknowledgment did not replay immutably: %v", err)
	}
	scope, err = repository.ReadInterruptedPostgresReplicationProtectedSourceTLSRetirement(
		ctx,
		ref,
		store.revision,
		actor,
		at,
	)
	if err != nil || scope.SeedReceiptRevision <= scope.LaunchRevision || scope.SeedReceiptEvidence.Validate() != nil ||
		scope.TLSRetiredRevision != receiptRevision || scope.TLSRetiredEvidence != receipt.Evidence {
		t.Fatalf("TLS retirement lost the exact next Seed proof: %v", err)
	}
	seed, err := repository.ReadInterruptedPostgresReplicationSeed(ctx, ref, store.revision, actor, at)
	if err != nil || seed.LaunchRevision != scope.LaunchRevision ||
		seed.SeedReceiptRevision != scope.SeedReceiptRevision ||
		seed.SeedReceiptEvidence != scope.SeedReceiptEvidence ||
		!slices.Contains(
			seed.Conditions,
			keyvalue.Condition{
				Key:         postgresReplicationProtectedSourceTLSRetiredKey(ref.WorkID),
				ModRevision: receiptRevision,
			},
		) {
		t.Fatalf("Seed handoff lost original helper or exact TLS receipt: %v", err)
	}
	loaded, err := repository.load(ctx, ref, store.revision)
	if err != nil || !loaded.view.ActiveAttempt || loaded.view.Attempt.Attempt.FinishedAt != nil {
		t.Fatalf("TLS-only retirement released Work: %v", err)
	}
	verifyAdmittedSeedRemovalFromObservation(t, store, ref, seed, at)
	verifyInterruptedSeedObservationReceipt(t, store, repository, ref, seed, at)
}
