package backingchange

import (
	"maps"
	"strings"
	"testing"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

// BAK-24: Losing storage transfer acknowledgement must preserve one
// admission and the exact data inode before serving creation.
func verifyInterruptedStorageTransfer(
	t *testing.T,
	original *mvccStore,
	ref AttemptRef,
	previous workexecution.Identity,
	hadGrant bool,
) {
	t.Helper()
	ctx := t.Context()
	store := &mvccStore{records: maps.Clone(original.records), revision: original.revision}
	repository, err := NewRepository(&protectedPostgresCleanupStore{mvccStore: store})
	if err != nil {
		t.Fatal(err)
	}
	loaded, err := repository.load(ctx, ref, store.revision)
	if err != nil {
		t.Fatal(err)
	}
	actor := previous
	actor.AgentID, actor.Generation = ids.New(ids.KindAgent), actor.Generation+1
	installPostgresReplicationInterruptionReplacement(t, store, actor)
	at := loaded.view.Attempt.Attempt.Deadline.Add(2 * time.Hour)
	shutdownKey := postgresReplicationPrivateShutdownObservationKey(ref.WorkID)
	saved, err := decode[storedPostgresReplicationPrivateShutdownObservation](
		postgresReplicationPrivateShutdownObservationKind,
		store.at(shutdownKey, store.revision),
		shutdownKey,
		store.revision,
	)
	if err != nil {
		t.Fatal(err)
	}
	if next := saved.RecordedAt.Add(time.Minute); next.After(at) {
		at = next
	}
	scope, err := repository.ReadInterruptedPostgresReplicationStorageTransfer(ctx, ref, store.revision, actor, at)
	if err != nil || scope.Shutdown.ObservationRevision <= scope.Shutdown.Grant.Revision ||
		scope.Shutdown.Promotion.EnableRevision != loaded.stateRevision ||
		(hadGrant != (scope.Grant.Revision > 0)) ||
		scope.ObservationRevision != 0 ||
		scope.Shutdown.Promotion.WriterFence.Replacement != actor {
		t.Fatalf("private storage transfer did not reopen exact current stopped custody: %v", err)
	}
	sessionKey := "/test/interrupted-postgres-transfer-session"
	expiredSession := putRollbackJoined(t, store, sessionKey, []byte("expired session"))
	currentSession := putRollbackJoined(t, store, sessionKey, []byte("current session"))
	session := []keyvalue.Condition{{Key: sessionKey, ModRevision: currentSession}}
	stale := []keyvalue.Condition{{Key: sessionKey, ModRevision: expiredSession}}
	if err := repository.ConfirmInterruptedPostgresReplicationStorageTransferDelivery(ctx, scope, session); err != nil {
		t.Fatal(err)
	}
	if !hadGrant {
		verifyFreshInterruptedStorageTransfer(t, store, repository, ref, scope, at, session, stale)
	}
	at = at.Add(time.Minute)
	scope, err = repository.ReadInterruptedPostgresReplicationStorageTransfer(ctx, ref, store.revision, actor, at)
	if err != nil || !scope.Grant.Replay || scope.Grant.Shutdown != scope.Shutdown.Observation ||
		!scope.Grant.ExpiresAt.Before(at) ||
		(hadGrant && scope.GrantActor != ref.Executor) ||
		(!hadGrant && (scope.GrantActor != actor || len(scope.GrantScopeSHA256) != 64)) {
		t.Fatalf("consumed transfer authority did not reopen read-only: %v", err)
	}
	if _, err := repository.PrepareInterruptedPostgresReplicationStorageTransfer(ctx, ref, store.revision, actor, true,
		strings.Repeat("3", 64), at); err == nil {
		t.Fatal("an expired accepted grant authorized a new transfer scope")
	}
	observed := testInterruptedStorageTransferObservation(scope, scope.Grant, at)
	request, report := recoverStorageTransferTestRequest(
		t,
		scope,
		executionplan.PostgresReplicationInterruptedStorageReport{
			Grant: &scope.Grant, Observation: &observed},
	)
	bad := observed
	bad.Data.Inode++
	if _, err := repository.PrepareInterruptedPostgresReplicationStorageTransferObservation(
		ctx,
		ref,
		store.revision,
		actor,
		bad,
		report.ScopeSHA256,
		at,
	); err == nil {
		t.Fatal("a different inode obtained storage transfer receipt")
	}
	prepared, err := repository.PrepareInterruptedPostgresReplicationStorageTransferObservation(
		ctx,
		ref,
		store.revision,
		actor,
		observed,
		report.ScopeSHA256,
		at,
	)
	if err != nil || len(prepared.Change.Mutations) != 1 {
		t.Fatalf("exact transfer checkpoint did not prepare one receipt: %v", err)
	}
	race := &mvccStore{records: maps.Clone(store.records), revision: store.revision}
	putRollbackJoined(t, race, postgresReplicationServingCreateKey(ref.WorkID), []byte("competing serving create"))
	rival, err := NewRepository(race)
	if err != nil {
		t.Fatal(err)
	}
	conflicting := prepared
	conflicting.Change.Mutations = keyvalue.CloneMutations(prepared.Change.Mutations)
	if _, err := rival.CommitInterruptedPostgresReplicationStorageTransferObservation(
		ctx,
		conflicting,
		session,
	); err == nil {
		t.Fatal("a serving create raced the native transfer receipt")
	}
	revision, err := repository.CommitInterruptedPostgresReplicationStorageTransferObservation(ctx, prepared, session)
	if err != nil || revision <= scope.Grant.Revision {
		t.Fatalf("exact storage custody readback did not commit: %v", err)
	}
	markFixtureFirstVersion(store, postgresReplicationStorageTransferObservationKey(ref.WorkID))
	t.Run(
		"interrupted_serving_create_after_recovered_storage",
		func(t *testing.T) { verifyInterruptedServingCreate(t, store, ref, actor, false) },
	)
	verifyPromotionTestReply(t, request, actor, executionplan.PostgresReplicationBridgeRetirementResult{
		StorageTransferObserved: &observed, Revision: revision, Evidence: prepared.Evidence})
	loaded, err = repository.load(ctx, ref, store.revision)
	if err != nil || loaded.stateRevision != scope.Shutdown.Promotion.EnableRevision ||
		loaded.view.Checkpoint.Record.Sequence != 7 ||
		store.at(postgresReplicationServingCreateKey(ref.WorkID), store.revision) != nil {
		t.Fatalf("storage transfer observation advanced serving or created a runtime: %v", err)
	}
	if _, err := repository.PrepareInterruptedPostgresReplicationStorageTransferObservation(
		ctx,
		ref,
		store.revision,
		actor,
		observed,
		strings.Repeat("4", 64),
		at.Add(time.Hour),
	); err == nil {
		t.Fatal("a changed scope hash could reopen transfer acknowledgement")
	}
	replayed, err := repository.PrepareInterruptedPostgresReplicationStorageTransferObservation(
		ctx,
		ref,
		store.revision,
		actor,
		observed,
		report.ScopeSHA256,
		at.Add(time.Hour),
	)
	if err != nil || replayed.ReplayRevision != revision || replayed.Evidence != prepared.Evidence ||
		len(replayed.Change.Mutations) != 0 {
		t.Fatalf("lost transfer acknowledgement did not reopen read-only: %v", err)
	}
	if result, err := repository.CommitInterruptedPostgresReplicationStorageTransferObservation(
		ctx,
		replayed,
		session,
	); err != nil ||
		result != revision ||
		store.revision != revision {
		t.Fatalf("exact transfer acknowledgement did not replay: %v", err)
	}
}

func verifyFreshInterruptedStorageTransfer(t *testing.T, store *mvccStore, repository *Repository, ref AttemptRef,
	scope InterruptedPostgresReplicationStorageTransfer, at time.Time, session, stale []keyvalue.Condition,
) {
	t.Helper()
	ctx := t.Context()
	actor := scope.Shutdown.Promotion.WriterFence.Replacement
	request, report := recoverStorageTransferTestRequest(
		t,
		scope,
		executionplan.PostgresReplicationInterruptedStorageReport{Admit: true},
	)
	prepared, err := repository.PrepareInterruptedPostgresReplicationStorageTransfer(
		ctx,
		ref,
		store.revision,
		actor,
		report.Admit,
		report.ScopeSHA256,
		at,
	)
	if err != nil || len(prepared.Change.Mutations) != 1 || prepared.Grant.Replay {
		t.Fatalf("exact recovered transfer did not prepare one physical grant: %v", err)
	}
	bad := prepared
	bad.Change.Mutations = keyvalue.CloneMutations(prepared.Change.Mutations)
	if _, err := repository.CommitInterruptedPostgresReplicationStorageTransfer(ctx, bad, stale); err == nil {
		t.Fatal("an expired session granted transfer")
	}
	revision, err := repository.CommitInterruptedPostgresReplicationStorageTransfer(ctx, prepared, session)
	if err != nil || revision <= scope.Shutdown.ObservationRevision {
		t.Fatalf("could not commit exact private transfer: %v", err)
	}
	markFixtureFirstVersion(store, postgresReplicationStorageTransferKey(ref.WorkID))
	grant := prepared.Grant
	grant.Revision = revision
	verifyPromotionTestReply(t, request, actor, executionplan.PostgresReplicationBridgeRetirementResult{
		StorageTransferGrant: &grant, Revision: revision, Evidence: prepared.Evidence})
	readAt := at.Add(time.Second)
	observed := testInterruptedStorageTransferObservation(scope, grant, readAt)
	_, observation := recoverStorageTransferTestRequest(
		t,
		scope,
		executionplan.PostgresReplicationInterruptedStorageReport{
			Grant: &grant, Observation: &observed},
	)
	if observation.ScopeSHA256 != report.ScopeSHA256 {
		t.Fatal("fresh private transfer lost its exact pre-admit wire scope")
	}
	verified, err := repository.PrepareInterruptedPostgresReplicationStorageTransferObservation(
		ctx,
		ref,
		store.revision,
		actor,
		observed,
		observation.ScopeSHA256,
		readAt,
	)
	if err != nil || len(verified.Change.Mutations) != 1 {
		t.Fatalf("fresh transfer readback could not use pre-admit scope: %v", err)
	}
	keyvalue.ClearMutationValues(verified.Change.Mutations)
	replayed, err := repository.PrepareInterruptedPostgresReplicationStorageTransfer(
		ctx,
		ref,
		store.revision,
		actor,
		true,
		report.ScopeSHA256,
		at.Add(time.Minute),
	)
	if err != nil || !replayed.Grant.Replay || replayed.ReplayRevision != revision ||
		len(replayed.Change.Mutations) != 0 {
		t.Fatalf("lost transfer grant ACK reopened dispatch: %v", err)
	}
	if result, err := repository.CommitInterruptedPostgresReplicationStorageTransfer(
		ctx,
		replayed,
		session,
	); err != nil ||
		result != revision {
		t.Fatalf("read-only transfer grant ACK did not replay: %v", err)
	}
	race := &mvccStore{records: maps.Clone(store.records), revision: store.revision}
	replacement := actor
	replacement.AgentID, replacement.Generation = ids.New(ids.KindAgent), actor.Generation+1
	installPostgresReplicationInterruptionReplacement(t, race, replacement)
	rival, err := NewRepository(race)
	if err != nil {
		t.Fatal(err)
	}
	held, err := rival.ReadInterruptedPostgresReplicationStorageTransfer(
		ctx,
		ref,
		race.revision,
		replacement,
		at.Add(time.Minute),
	)
	if err != nil || held.GrantActor != actor || !held.Grant.Replay || held.Grant.Revision != revision ||
		held.GrantScopeSHA256 != report.ScopeSHA256 {
		t.Fatalf("a new Agent lost existing read-only transfer authority: %v", err)
	}
	if _, err := rival.CommitInterruptedPostgresReplicationStorageTransfer(ctx, replayed, session); err == nil {
		t.Fatal("previous transfer actor could still ACK after replacement")
	}
}

func testInterruptedStorageTransferObservation(scope InterruptedPostgresReplicationStorageTransfer,
	grant change.PostgresReplicationStorageTransferGrant, at time.Time,
) change.PostgresReplicationStorageTransferObservation {
	standby := grant.ShutdownGrant.Promotion.Intent.Standby
	return change.PostgresReplicationStorageTransferObservation{GrantRevision: grant.Revision,
		ShutdownEvidence: scope.Shutdown.ObservationEvidence, VolumeID: standby.CandidateVolume,
		Data: standby.Created.Placement.DataStorage, ObservedAt: at}
}

func recoverStorageTransferTestRequest(
	t *testing.T,
	scope InterruptedPostgresReplicationStorageTransfer,
	report executionplan.PostgresReplicationInterruptedStorageReport,
) (*agentpb.BackingChangePostgresReplicationBridgeRetirementRequest, executionplan.PostgresReplicationInterruptedStorageReport) {
	t.Helper()
	wire := interruptedStorageTransferTestWire(scope)
	delivery, err := executionplan.EncodePostgresReplicationBridgeRetirementDelivery(wire)
	if err != nil {
		t.Fatalf("storage transfer scope did not encode: %v", err)
	}
	request, err := executionplan.EncodePostgresReplicationInterruptedStorageRequest(delivery.GetScope(), report)
	if err != nil {
		t.Fatalf("storage transfer report did not encode: %v", err)
	}
	_, opened, err := executionplan.DecodePostgresReplicationInterruptedStorageRequest(
		request,
		scope.Shutdown.Promotion.WriterFence.Replacement,
	)
	if err != nil {
		t.Fatalf("storage transfer report did not reopen: %v", err)
	}
	return request, opened
}

func interruptedStorageTransferTestWire(
	scope InterruptedPostgresReplicationStorageTransfer,
) executionplan.PostgresReplicationBridgeRetirementScope {
	wire := interruptedShutdownTestWire(scope.Shutdown)
	storage := &executionplan.PostgresReplicationInterruptedStorageScope{Shutdown: scope.Shutdown.Observation,
		ShutdownRevision: scope.Shutdown.ObservationRevision, ShutdownEvidence: scope.Shutdown.ObservationEvidence,
		ShutdownRecordedAt: scope.Shutdown.ObservationRecordedAt}
	if scope.Grant.Revision != 0 {
		storage.Grant = &executionplan.PostgresReplicationInterruptedStorageGrant{Revision: scope.Grant.Revision,
			AdmittedAt: scope.Grant.AdmittedAt, ExpiresAt: scope.Grant.ExpiresAt}
	}
	wire.WriterFenceRecovery.VerifyFinalData.BeforeEnable.Promotion.Shutdown.Storage = storage
	return wire
}
