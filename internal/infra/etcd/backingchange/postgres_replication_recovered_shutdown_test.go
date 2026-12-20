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

// BAK-24: Losing shutdown acknowledgement must preserve only one signal
// admission while proving the exact clean control checkpoint before transfer.
func verifyInterruptedPrivateShutdown(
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
	scope, err := repository.ReadInterruptedPostgresReplicationPrivateShutdown(ctx, ref, store.revision, actor, at)
	if err != nil || scope.Promotion.ObservationRevision <= scope.Promotion.Grant.Revision ||
		scope.Promotion.EnableRevision != loaded.stateRevision ||
		(hadGrant != (scope.Grant.Revision > 0)) ||
		scope.ObservationRevision != 0 ||
		scope.Promotion.WriterFence.Replacement != actor {
		t.Fatalf("private shutdown did not reopen exact current promotion custody: %v", err)
	}
	sessionKey := "/test/interrupted-postgres-shutdown-session"
	expiredSession := putRollbackJoined(t, store, sessionKey, []byte("expired session"))
	currentSession := putRollbackJoined(t, store, sessionKey, []byte("current session"))
	session := []keyvalue.Condition{{Key: sessionKey, ModRevision: currentSession}}
	stale := []keyvalue.Condition{{Key: sessionKey, ModRevision: expiredSession}}
	if err := repository.ConfirmInterruptedPostgresReplicationPrivateShutdownDelivery(ctx, scope, session); err != nil {
		t.Fatal(err)
	}
	if !hadGrant {
		verifyFreshInterruptedPrivateShutdown(t, store, repository, ref, scope, at, session, stale)
	}
	at = at.Add(time.Minute)
	scope, err = repository.ReadInterruptedPostgresReplicationPrivateShutdown(ctx, ref, store.revision, actor, at)
	if err != nil || !scope.Grant.Replay || scope.Grant.Promotion != scope.Promotion.Observation ||
		!scope.Grant.ExpiresAt.Before(at) ||
		(hadGrant && scope.GrantActor != ref.Executor) ||
		(!hadGrant && (scope.GrantActor != actor || len(scope.GrantScopeSHA256) != 64)) {
		t.Fatalf("consumed shutdown authority did not reopen read-only: %v", err)
	}
	if _, err := repository.PrepareInterruptedPostgresReplicationPrivateShutdown(ctx, ref, store.revision, actor, true,
		strings.Repeat("3", 64), at); err == nil {
		t.Fatal("an expired accepted grant authorized a new shutdown scope")
	}
	observed := testInterruptedShutdownObservation(scope, scope.Grant, at)
	request, report := recoverShutdownTestRequest(t, scope, executionplan.PostgresReplicationInterruptedShutdownReport{
		Grant: &scope.Grant, Observation: &observed})
	bad := observed
	bad.StartedAt = bad.StartedAt.Add(time.Second)
	if _, err := repository.PrepareInterruptedPostgresReplicationPrivateShutdownObservation(
		ctx,
		ref,
		store.revision,
		actor,
		bad,
		report.ScopeSHA256,
		at,
	); err == nil {
		t.Fatal("a different startup process obtained a clean shutdown receipt")
	}
	prepared, err := repository.PrepareInterruptedPostgresReplicationPrivateShutdownObservation(
		ctx,
		ref,
		store.revision,
		actor,
		observed,
		report.ScopeSHA256,
		at,
	)
	if err != nil || len(prepared.Change.Mutations) != 1 {
		t.Fatalf("exact shutdown checkpoint did not prepare one receipt: %v", err)
	}
	race := &mvccStore{records: maps.Clone(store.records), revision: store.revision}
	putRollbackJoined(t, race, postgresReplicationStorageTransferKey(ref.WorkID), []byte("competing storage transfer"))
	rival, err := NewRepository(race)
	if err != nil {
		t.Fatal(err)
	}
	conflicting := prepared
	conflicting.Change.Mutations = keyvalue.CloneMutations(prepared.Change.Mutations)
	if _, err := rival.CommitInterruptedPostgresReplicationPrivateShutdownObservation(
		ctx,
		conflicting,
		session,
	); err == nil {
		t.Fatal("a storage transfer raced the native shutdown receipt")
	}
	revision, err := repository.CommitInterruptedPostgresReplicationPrivateShutdownObservation(ctx, prepared, session)
	if err != nil || revision <= scope.Grant.Revision {
		t.Fatalf("exact clean shutdown readback did not commit: %v", err)
	}
	markFixtureFirstVersion(store, postgresReplicationPrivateShutdownObservationKey(ref.WorkID))
	if scope.Promotion.BeforeEnable != nil {
		t.Run("interrupted_storage_transfer_after_recovered_shutdown", func(t *testing.T) {
			verifyInterruptedStorageTransfer(t, store, ref, actor, false)
		})
	} else {
		transfer, err := repository.ReadInterruptedPostgresReplicationStorageTransfer(ctx, ref, revision, actor,
			at.Add(time.Minute))
		if err != nil || transfer.Shutdown.ObservationRevision != revision ||
			transfer.Shutdown.Observation != observed || transfer.Grant.Revision != 0 {
			t.Fatalf("recovered shutdown did not reopen exact storage transfer authority: %v", err)
		}
	}
	verifyPromotionTestReply(t, request, actor, executionplan.PostgresReplicationBridgeRetirementResult{
		PrivateShutdownObserved: &observed, Revision: revision, Evidence: prepared.Evidence})
	loaded, err = repository.load(ctx, ref, store.revision)
	if err != nil || loaded.stateRevision != scope.Promotion.EnableRevision ||
		loaded.view.Checkpoint.Record.Sequence != 7 ||
		store.at(postgresReplicationStorageTransferKey(ref.WorkID), store.revision) != nil {
		t.Fatalf("private shutdown observation advanced serving or transferred storage: %v", err)
	}
	if _, err := repository.PrepareInterruptedPostgresReplicationPrivateShutdownObservation(
		ctx,
		ref,
		store.revision,
		actor,
		observed,
		strings.Repeat("4", 64),
		at.Add(time.Hour),
	); err == nil {
		t.Fatal("a changed scope hash could reopen shutdown acknowledgement")
	}
	replayed, err := repository.PrepareInterruptedPostgresReplicationPrivateShutdownObservation(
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
		t.Fatalf("lost shutdown acknowledgement did not reopen read-only: %v", err)
	}
	if result, err := repository.CommitInterruptedPostgresReplicationPrivateShutdownObservation(
		ctx,
		replayed,
		session,
	); err != nil ||
		result != revision ||
		store.revision != revision {
		t.Fatalf("exact shutdown acknowledgement did not replay: %v", err)
	}
}

func verifyFreshInterruptedPrivateShutdown(t *testing.T, store *mvccStore, repository *Repository, ref AttemptRef,
	scope InterruptedPostgresReplicationPrivateShutdown, at time.Time, session, stale []keyvalue.Condition,
) {
	t.Helper()
	ctx := t.Context()
	actor := scope.Promotion.WriterFence.Replacement
	request, report := recoverShutdownTestRequest(
		t,
		scope,
		executionplan.PostgresReplicationInterruptedShutdownReport{Admit: true},
	)
	prepared, err := repository.PrepareInterruptedPostgresReplicationPrivateShutdown(
		ctx,
		ref,
		store.revision,
		actor,
		report.Admit,
		report.ScopeSHA256,
		at,
	)
	if err != nil || len(prepared.Change.Mutations) != 1 || prepared.Grant.Replay {
		t.Fatalf("exact recovered shutdown did not prepare one physical grant: %v", err)
	}
	bad := prepared
	bad.Change.Mutations = keyvalue.CloneMutations(prepared.Change.Mutations)
	if _, err := repository.CommitInterruptedPostgresReplicationPrivateShutdown(ctx, bad, stale); err == nil {
		t.Fatal("an expired session granted shutdown")
	}
	revision, err := repository.CommitInterruptedPostgresReplicationPrivateShutdown(ctx, prepared, session)
	if err != nil || revision <= scope.Promotion.ObservationRevision {
		t.Fatalf("could not commit exact private shutdown: %v", err)
	}
	markFixtureFirstVersion(store, postgresReplicationPrivateShutdownKey(ref.WorkID))
	grant := prepared.Grant
	grant.Revision = revision
	verifyPromotionTestReply(t, request, actor, executionplan.PostgresReplicationBridgeRetirementResult{
		PrivateShutdownGrant: &grant, Revision: revision, Evidence: prepared.Evidence})
	readAt := at.Add(time.Second)
	observed := testInterruptedShutdownObservation(scope, grant, readAt)
	_, observation := recoverShutdownTestRequest(t, scope, executionplan.PostgresReplicationInterruptedShutdownReport{
		Grant: &grant, Observation: &observed})
	if observation.ScopeSHA256 != report.ScopeSHA256 {
		t.Fatal("fresh private shutdown lost its exact pre-admit wire scope")
	}
	verified, err := repository.PrepareInterruptedPostgresReplicationPrivateShutdownObservation(
		ctx,
		ref,
		store.revision,
		actor,
		observed,
		observation.ScopeSHA256,
		readAt,
	)
	if err != nil || len(verified.Change.Mutations) != 1 {
		t.Fatalf("fresh shutdown readback could not use pre-admit scope: %v", err)
	}
	keyvalue.ClearMutationValues(verified.Change.Mutations)
	replayed, err := repository.PrepareInterruptedPostgresReplicationPrivateShutdown(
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
		t.Fatalf("lost shutdown grant ACK reopened dispatch: %v", err)
	}
	if result, err := repository.CommitInterruptedPostgresReplicationPrivateShutdown(
		ctx,
		replayed,
		session,
	); err != nil ||
		result != revision {
		t.Fatalf("read-only shutdown grant ACK did not replay: %v", err)
	}
	race := &mvccStore{records: maps.Clone(store.records), revision: store.revision}
	replacement := actor
	replacement.AgentID, replacement.Generation = ids.New(ids.KindAgent), actor.Generation+1
	installPostgresReplicationInterruptionReplacement(t, race, replacement)
	rival, err := NewRepository(race)
	if err != nil {
		t.Fatal(err)
	}
	held, err := rival.ReadInterruptedPostgresReplicationPrivateShutdown(
		ctx,
		ref,
		race.revision,
		replacement,
		at.Add(time.Minute),
	)
	if err != nil || held.GrantActor != actor || !held.Grant.Replay || held.Grant.Revision != revision ||
		held.GrantScopeSHA256 != report.ScopeSHA256 {
		t.Fatalf("a new Agent lost existing read-only shutdown authority: %v", err)
	}
	if _, err := rival.CommitInterruptedPostgresReplicationPrivateShutdown(ctx, replayed, session); err == nil {
		t.Fatal("previous shutdown actor could still ACK after replacement")
	}
}

func testInterruptedShutdownObservation(scope InterruptedPostgresReplicationPrivateShutdown,
	grant change.PostgresReplicationPrivateShutdownGrant, at time.Time,
) change.PostgresReplicationPrivateShutdownObservation {
	finished := minPostgresReplicationBridgeDeadline(at, grant.ExpiresAt)
	return change.PostgresReplicationPrivateShutdownObservation{
		GrantRevision:     grant.Revision,
		PromotionEvidence: scope.Promotion.ObservationEvidence,
		StartedAt:         grant.Promotion.Intent.Standby.Observation.StartedAt,
		FinishedAt:        finished,
		ObservedAt:        at,
		ControlSHA256:     [32]byte{1},
		Checkpoint:        grant.Promotion.Promoted,
	}
}

func recoverShutdownTestRequest(
	t *testing.T,
	scope InterruptedPostgresReplicationPrivateShutdown,
	report executionplan.PostgresReplicationInterruptedShutdownReport,
) (*agentpb.BackingChangePostgresReplicationBridgeRetirementRequest, executionplan.PostgresReplicationInterruptedShutdownReport) {
	t.Helper()
	wire := interruptedShutdownTestWire(scope)
	delivery, err := executionplan.EncodePostgresReplicationBridgeRetirementDelivery(wire)
	if err != nil {
		t.Fatalf("private shutdown scope did not encode: %v", err)
	}
	request, err := executionplan.EncodePostgresReplicationInterruptedShutdownRequest(delivery.GetScope(), report)
	if err != nil {
		t.Fatalf("private shutdown report did not encode: %v", err)
	}
	_, opened, err := executionplan.DecodePostgresReplicationInterruptedShutdownRequest(
		request,
		scope.Promotion.WriterFence.Replacement,
	)
	if err != nil {
		t.Fatalf("private shutdown report did not reopen: %v", err)
	}
	return request, opened
}

func interruptedShutdownTestWire(
	scope InterruptedPostgresReplicationPrivateShutdown,
) executionplan.PostgresReplicationBridgeRetirementScope {
	wire := interruptedPromotionTestWire(scope.Promotion)
	shutdown := &executionplan.PostgresReplicationInterruptedShutdownScope{Promotion: scope.Promotion.Observation,
		PromotionRevision: scope.Promotion.ObservationRevision, PromotionEvidence: scope.Promotion.ObservationEvidence,
		PromotionRecordedAt: scope.Promotion.ObservationRecordedAt}
	if scope.Grant.Revision != 0 {
		shutdown.Grant = &scope.Grant
	}
	wire.WriterFenceRecovery.VerifyFinalData.BeforeEnable.Promotion.Shutdown = shutdown
	return wire
}
