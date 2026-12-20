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

// BAK-24: Losing promotion acknowledgement must preserve its one physical
// admission while a replacement either proves a private timeline or waits.
func verifyInterruptedPrivatePromotion(
	t *testing.T,
	original *mvccStore,
	ref AttemptRef,
	previous workexecution.Identity,
	hadGrant, recoveredParent bool,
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
	at := loaded.view.Attempt.Attempt.Deadline.Add(time.Hour)
	scope, err := repository.ReadInterruptedPostgresReplicationPrivatePromotion(ctx, ref, store.revision, actor, at)
	if err != nil || scope.EnableRevision != loaded.stateRevision ||
		scope.Intent.Effect != *loaded.state.Cutover.Pending ||
		(hadGrant != (scope.Grant.Revision > 0)) ||
		(recoveredParent != (scope.BeforeEnable != nil)) ||
		scope.ObservationRevision != 0 ||
		scope.WriterFence.Replacement != actor {
		t.Fatalf("private promotion did not reopen exact standby and prior grant: %v", err)
	}
	sessionKey := "/test/interrupted-postgres-promotion-session"
	expiredSession := putRollbackJoined(t, store, sessionKey, []byte("expired session"))
	currentSession := putRollbackJoined(t, store, sessionKey, []byte("current session"))
	session := []keyvalue.Condition{{Key: sessionKey, ModRevision: currentSession}}
	stale := []keyvalue.Condition{{Key: sessionKey, ModRevision: expiredSession}}
	if err := repository.ConfirmInterruptedPostgresReplicationPrivatePromotionDelivery(
		ctx,
		scope,
		session,
	); err != nil {
		t.Fatal(err)
	}
	if !hadGrant {
		verifyFreshInterruptedPrivatePromotion(t, store, repository, ref, scope, at, session, stale)
	}
	at = at.Add(time.Minute)
	scope, err = repository.ReadInterruptedPostgresReplicationPrivatePromotion(ctx, ref, store.revision, actor, at)
	if err != nil || !scope.Grant.Replay || scope.Grant.Revision <= scope.EnableRevision ||
		!scope.Grant.ExpiresAt.Before(at) ||
		(hadGrant && scope.GrantActor != ref.Executor) ||
		(!hadGrant && (scope.GrantActor != actor || len(scope.GrantScopeSHA256) != 64)) {
		t.Fatalf("a consumed physical grant did not reopen read-only: %v", err)
	}
	preflight := scope.Grant.Preflight
	preflight.ObservedAt = at
	if _, err := repository.PrepareInterruptedPostgresReplicationPrivatePromotion(
		ctx,
		ref,
		store.revision,
		actor,
		&preflight,
		strings.Repeat("3", 64),
		at,
	); err == nil {
		t.Fatal("an expired accepted grant authorized fresh dispatch")
	}
	verifyInterruptedPrivatePromotionObservation(t, store, repository, ref, scope, at, session)
}

func verifyFreshInterruptedPrivatePromotion(t *testing.T, store *mvccStore, repository *Repository, ref AttemptRef,
	scope InterruptedPostgresReplicationPrivatePromotion, at time.Time, session, stale []keyvalue.Condition,
) {
	t.Helper()
	ctx := t.Context()
	actor := scope.WriterFence.Replacement
	candidate, err := change.OpenPostgresReplicationReplayCandidate(
		scope.WriterFence.Plan,
		scope.Stage,
		scope.ReplayEvidence,
		scope.Replay.Proof,
		scope.Cutoff.Cutoff,
	)
	if err != nil {
		t.Fatal(err)
	}
	replay := candidate.Replay
	if scope.BeforeEnable != nil {
		replay = scope.BeforeEnable.Replay
	}
	preflight := change.PostgresReplicationPrivatePromotionPreflight{
		Intent:           scope.Intent,
		Replay:           replay,
		PrivateOnly:      true,
		OriginalIsolated: true,
		ObservedAt:       at,
	}
	request, report := recoverPromotionTestRequest(
		t,
		scope,
		executionplan.PostgresReplicationInterruptedPromotionReport{Preflight: &preflight},
	)
	prepared, err := repository.PrepareInterruptedPostgresReplicationPrivatePromotion(ctx, ref, store.revision, actor,
		report.Preflight, report.ScopeSHA256, at)
	if err != nil || len(prepared.Change.Mutations) != 1 || prepared.Grant.Replay {
		t.Fatalf("exact fresh promotion did not prepare one physical grant: %v", err)
	}
	bad := prepared
	bad.Change.Mutations = keyvalue.CloneMutations(prepared.Change.Mutations)
	if _, err := repository.CommitInterruptedPostgresReplicationPrivatePromotion(ctx, bad, stale); err == nil {
		t.Fatal("an expired session granted private promotion")
	}
	revision, err := repository.CommitInterruptedPostgresReplicationPrivatePromotion(ctx, prepared, session)
	if err != nil || revision <= scope.EnableRevision {
		t.Fatalf("could not commit exact private promotion: %v", err)
	}
	markFixtureFirstVersion(store, postgresReplicationPrivatePromotionKey(ref.WorkID))
	grant := prepared.Grant
	grant.Revision = revision
	verifyPromotionTestReply(t, request, actor, executionplan.PostgresReplicationBridgeRetirementResult{
		PrivatePromotionGrant: &grant, Revision: revision, Evidence: prepared.Evidence})
	verifyFreshPromotionReportScope(t, store, ref, scope, grant, report.ScopeSHA256, at.Add(time.Second))
	replayed, err := repository.PrepareInterruptedPostgresReplicationPrivatePromotion(ctx, ref, store.revision, actor,
		report.Preflight, report.ScopeSHA256, at.Add(time.Minute))
	if err != nil || !replayed.Grant.Replay || replayed.ReplayRevision != revision ||
		len(replayed.Change.Mutations) != 0 {
		t.Fatalf("lost initial grant reply reopened dispatch: %v", err)
	}
	if result, err := repository.CommitInterruptedPostgresReplicationPrivatePromotion(
		ctx,
		replayed,
		session,
	); err != nil ||
		result != revision {
		t.Fatalf("read-only grant ACK did not replay: %v", err)
	}
	race := &mvccStore{records: maps.Clone(store.records), revision: store.revision}
	replacement := actor
	replacement.AgentID, replacement.Generation = ids.New(ids.KindAgent), actor.Generation+1
	installPostgresReplicationInterruptionReplacement(t, race, replacement)
	rival, err := NewRepository(race)
	if err != nil {
		t.Fatal(err)
	}
	held, err := rival.ReadInterruptedPostgresReplicationPrivatePromotion(
		ctx,
		ref,
		race.revision,
		replacement,
		at.Add(time.Minute),
	)
	if err != nil || held.GrantActor != actor || !held.Grant.Replay || held.Grant.Revision != revision ||
		held.GrantScopeSHA256 != report.ScopeSHA256 {
		t.Fatalf("new Agent did not inherit exact read-only predecessor scope: %v", err)
	}
	if _, err := rival.CommitInterruptedPostgresReplicationPrivatePromotion(ctx, replayed, session); err == nil {
		t.Fatal("the predecessor retained its authenticated session after Agent replacement")
	}
}

func verifyFreshPromotionReportScope(
	t *testing.T,
	original *mvccStore,
	ref AttemptRef,
	ungranted InterruptedPostgresReplicationPrivatePromotion,
	grant change.PostgresReplicationPrivatePromotionGrant,
	expectedScope string,
	at time.Time,
) {
	t.Helper()
	store := &mvccStore{records: maps.Clone(original.records), revision: original.revision}
	repository, err := NewRepository(&protectedPostgresCleanupStore{mvccStore: store})
	if err != nil {
		t.Fatal(err)
	}
	observed := testInterruptedPromotionObservation(grant, at)
	_, report := recoverPromotionTestRequest(t, ungranted, executionplan.PostgresReplicationInterruptedPromotionReport{
		Grant: &grant, Observation: &observed})
	if report.ScopeSHA256 != expectedScope {
		t.Fatal("fresh promotion response did not bind the exact pre-admit scope")
	}
	prepared, err := repository.PrepareInterruptedPostgresReplicationPrivatePromotionObservation(
		t.Context(),
		ref,
		store.revision,
		ungranted.WriterFence.Replacement,
		observed,
		report.ScopeSHA256,
		at,
	)
	if err != nil || len(prepared.Change.Mutations) != 1 {
		t.Fatalf("fresh promotion acknowledgement lost its pre-admit binding: %v", err)
	}
	keyvalue.ClearMutationValues(prepared.Change.Mutations)
}

func testInterruptedPromotionObservation(grant change.PostgresReplicationPrivatePromotionGrant,
	at time.Time,
) change.PostgresReplicationPrivatePromotionObservation {
	intent := grant.Preflight.Intent
	promoted := intent.Source
	promoted.Timeline++
	promoted.FlushLSN = grant.Preflight.Replay.ReplayLSN
	return change.PostgresReplicationPrivatePromotionObservation{GrantRevision: grant.Revision, Intent: intent,
		Promoted: promoted, ParentTimeline: intent.Source.Timeline, ForkLSN: grant.Preflight.Replay.ReplayLSN,
		OriginalIsolated: true, PrivateOnly: true, ObservedAt: at}
}

func verifyInterruptedPrivatePromotionObservation(
	t *testing.T,
	store *mvccStore,
	repository *Repository,
	ref AttemptRef,
	scope InterruptedPostgresReplicationPrivatePromotion,
	at time.Time,
	session []keyvalue.Condition,
) {
	t.Helper()
	ctx := t.Context()
	actor := scope.WriterFence.Replacement
	observed := testInterruptedPromotionObservation(scope.Grant, at)
	request, report := recoverPromotionTestRequest(
		t,
		scope,
		executionplan.PostgresReplicationInterruptedPromotionReport{
			Grant: &scope.Grant, Observation: &observed},
	)
	bad := observed
	bad.InRecovery = true
	if _, err := repository.PrepareInterruptedPostgresReplicationPrivatePromotionObservation(
		ctx,
		ref,
		store.revision,
		actor,
		bad,
		report.ScopeSHA256,
		at,
	); err == nil {
		t.Fatal("a standby still in recovery was credited as promoted")
	}
	prepared, err := repository.PrepareInterruptedPostgresReplicationPrivatePromotionObservation(
		ctx,
		ref,
		store.revision,
		actor,
		observed,
		report.ScopeSHA256,
		at,
	)
	if err != nil || len(prepared.Change.Mutations) != 1 {
		t.Fatalf("exact private timeline did not prepare one receipt: %v", err)
	}
	race := &mvccStore{records: maps.Clone(store.records), revision: store.revision}
	putRollbackJoined(
		t,
		race,
		postgresReplicationStorageTransferKey(ref.WorkID),
		[]byte("conflicting storage transfer"),
	)
	rival, err := NewRepository(&protectedPostgresCleanupStore{mvccStore: race})
	if err != nil {
		t.Fatal(err)
	}
	competing := prepared
	competing.Change.Mutations = keyvalue.CloneMutations(prepared.Change.Mutations)
	if _, err := rival.CommitInterruptedPostgresReplicationPrivatePromotionObservation(
		ctx,
		competing,
		session,
	); err == nil {
		t.Fatal("promotion observation raced storage transfer")
	}
	revision, err := repository.CommitInterruptedPostgresReplicationPrivatePromotionObservation(ctx, prepared, session)
	if err != nil || revision <= scope.Grant.Revision {
		t.Fatalf("exact private promotion readback was not recorded: %v", err)
	}
	markFixtureFirstVersion(store, postgresReplicationPrivatePromotionObservationKey(ref.WorkID))
	if scope.BeforeEnable != nil {
		t.Run("interrupted_private_shutdown_after_recovered_promotion", func(t *testing.T) {
			verifyInterruptedPrivateShutdown(t, store, ref, actor, false)
		})
	} else {
		shutdown, err := repository.ReadInterruptedPostgresReplicationPrivateShutdown(ctx, ref, revision, actor,
			at.Add(time.Minute))
		if err != nil || shutdown.Promotion.ObservationRevision != revision ||
			shutdown.Promotion.Observation != observed || shutdown.Grant.Revision != 0 {
			t.Fatalf("recovered promotion did not reopen exact private shutdown authority: %v", err)
		}
	}
	verifyPromotionTestReply(t, request, actor, executionplan.PostgresReplicationBridgeRetirementResult{
		PrivatePromotionObserved: &observed, Revision: revision, Evidence: prepared.Evidence})
	loaded, err := repository.load(ctx, ref, store.revision)
	if err != nil || loaded.stateRevision != scope.EnableRevision || loaded.view.Checkpoint.Record.Sequence != 7 ||
		store.at(postgresReplicationStorageTransferKey(ref.WorkID), store.revision) != nil {
		t.Fatalf("private readback advanced serving stage or touched storage: %v", err)
	}
	replayed, err := repository.PrepareInterruptedPostgresReplicationPrivatePromotionObservation(
		ctx,
		ref,
		store.revision,
		actor,
		observed,
		report.ScopeSHA256,
		at.Add(time.Hour),
	)
	if err != nil || replayed.ReplayRevision != revision || len(replayed.Change.Mutations) != 0 {
		t.Fatalf("exact observation ACK did not reopen read-only: %v", err)
	}
	if _, err := repository.PrepareInterruptedPostgresReplicationPrivatePromotionObservation(
		ctx,
		ref,
		store.revision,
		actor,
		observed,
		strings.Repeat("3", 64),
		at.Add(time.Hour),
	); err == nil {
		t.Fatal("changed original scope hash replayed private promotion readback")
	}
	if result, err := repository.CommitInterruptedPostgresReplicationPrivatePromotionObservation(
		ctx,
		replayed,
		session,
	); err != nil ||
		result != revision ||
		store.revision != revision {
		t.Fatalf("readback ACK failed its exact native guards: %v", err)
	}
}

func recoverPromotionTestRequest(
	t *testing.T,
	scope InterruptedPostgresReplicationPrivatePromotion,
	report executionplan.PostgresReplicationInterruptedPromotionReport,
) (*agentpb.BackingChangePostgresReplicationBridgeRetirementRequest, executionplan.PostgresReplicationInterruptedPromotionReport) {
	t.Helper()
	wire := interruptedPromotionTestWire(scope)
	delivery, err := executionplan.EncodePostgresReplicationBridgeRetirementDelivery(wire)
	if err != nil {
		t.Fatalf("private promotion scope did not encode: %v", err)
	}
	request, err := executionplan.EncodePostgresReplicationInterruptedPromotionRequest(delivery.GetScope(), report)
	if err != nil {
		t.Fatalf("private promotion request did not encode: %v", err)
	}
	_, opened, err := executionplan.DecodePostgresReplicationInterruptedPromotionRequest(
		request,
		scope.WriterFence.Replacement,
	)
	if err != nil {
		t.Fatalf("private promotion request did not reopen: %v", err)
	}
	return request, opened
}

func interruptedPromotionTestWire(
	scope InterruptedPostgresReplicationPrivatePromotion,
) executionplan.PostgresReplicationBridgeRetirementScope {
	wire := writerFenceTestWire(scope.WriterFence)
	wire.Cutover = scope.Stage
	promotion := &executionplan.PostgresReplicationInterruptedPromotionScope{
		Intent:           scope.Intent,
		EnableEvidence:   scope.EnableEvidence,
		EnableRecordedAt: scope.EnableRecordedAt,
		Readback:         scope.BeforeEnable,
	}
	if scope.Grant.Revision != 0 {
		promotion.Grant = &scope.Grant
	}
	wire.WriterFenceRecovery.VerifyFinalData = &executionplan.PostgresReplicationVerifyFinalDataRecoveryScope{
		Cutoff:         scope.Cutoff.Cutoff,
		CutoffRevision: scope.CutoffRevision,
		CutoffEvidence: scope.CutoffEvidence,
		GrantRevision:  scope.GrantRevision,
		GrantEvidence:  scope.InterruptedPostgresReplicationReplay.GrantEvidence,
		RecoveryDrain:  scope.WriterFence.RecoveryDrainGrant,
		BeforeEnable: &executionplan.PostgresReplicationBeforeEnableScope{
			Replay:           scope.Replay.Proof,
			ReplayReceipt:    scope.ReplayReceipt,
			ReplayRevision:   scope.ReplayRevision,
			ReplayRecordedAt: scope.ReplayRecordedAt,
			Enable:           scope.Enable,
			Promotion:        promotion,
		},
	}
	return wire
}

func verifyPromotionTestReply(t *testing.T, request *agentpb.BackingChangePostgresReplicationBridgeRetirementRequest,
	actor workexecution.Identity, result executionplan.PostgresReplicationBridgeRetirementResult,
) {
	t.Helper()
	reply, err := executionplan.EncodePostgresReplicationBridgeRetirementReply(request, result)
	if err != nil {
		t.Fatalf("private promotion result did not encode: %v", err)
	}
	opened, err := executionplan.OpenPostgresReplicationBridgeRetirementReply(reply, request, actor)
	if err != nil || opened.Revision != result.Revision || opened.Evidence != result.Evidence {
		t.Fatalf("recovered private promotion reply lost exact durable identity: %v", err)
	}
}
