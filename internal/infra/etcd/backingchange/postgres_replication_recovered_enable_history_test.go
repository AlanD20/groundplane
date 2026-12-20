package backingchange

import (
	"maps"
	"testing"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

// BAK-24: Losing an Agent after final standby verification must reopen the
// exact WAL proof while leaving candidate promotion unadmitted.
func verifyInterruptedPostgresEnableHistory(
	t *testing.T,
	original *mvccStore,
	ref AttemptRef,
	previous workexecution.Identity,
	continueRecovery bool,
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
	scope, err := repository.ReadInterruptedPostgresReplicationEnableCandidate(ctx, ref, store.revision, actor, at)
	if err != nil || scope.ReplayRevision != loaded.stateRevision || scope.WriterFence.Replacement != actor ||
		scope.Enable.Sequence != 4 || scope.Enable.Step != change.EnableCandidate || scope.ReplayReceipt != loaded.state.Cutover.Receipts[2] ||
		scope.Replay.Reference != scope.ReplayReceipt.Proof || scope.ReplayEvidence != scope.ReplayReceipt.Proof ||
		scope.GrantRevision <= scope.CutoffRevision || scope.GrantRevision >= scope.ReplayRevision || scope.GrantEvidence.Validate() != nil ||
		scope.Replay.CutoffEvidence != scope.CutoffEvidence || scope.WriterFence.StandbyCreate.Revision <= 0 ||
		!scope.ReplayRecordedAt.Equal(loaded.view.Checkpoint.Record.RecordedAt) {
		t.Fatalf("pre-promotion scope failed exact prior WAL or standby authority: %v", err)
	}
	if err := change.OpenPostgresReplicationReplay(scope.WriterFence.Plan, scope.Stage, scope.Replay.Reference,
		scope.Replay.Proof, scope.Cutoff.Cutoff); err != nil {
		t.Fatal(err)
	}
	request, report := verifyInterruptedEnableHistoryWire(t, scope, at)
	sessionKey := "/test/interrupted-postgres-enable-session"
	expiredSession := putRollbackJoined(t, store, sessionKey, []byte("expired session"))
	currentSession := putRollbackJoined(t, store, sessionKey, []byte("current session"))
	if err := repository.ConfirmInterruptedPostgresReplicationEnableCandidateDelivery(ctx, scope,
		[]keyvalue.Condition{{Key: sessionKey, ModRevision: expiredSession}}); err == nil {
		t.Fatal("pre-promotion probe accepted stale authenticated session")
	}
	before := store.revision
	if err := repository.ConfirmInterruptedPostgresReplicationEnableCandidateDelivery(ctx, scope,
		[]keyvalue.Condition{{Key: sessionKey, ModRevision: currentSession}}); err != nil {
		t.Fatal(err)
	}
	if store.revision != before || store.at(GrantKey(ref.WorkID, 4), store.revision) != nil {
		t.Fatal("pre-promotion delivery created host authority")
	}
	for _, key := range []string{
		GrantKey(ref.WorkID, 4), postgresReplicationPrivatePromotionKey(ref.WorkID),
		postgresReplicationStorageTransferKey(ref.WorkID), postgresReplicationReplayKey(ref.WorkID),
	} {
		race := &mvccStore{records: maps.Clone(store.records), revision: store.revision}
		putRollbackJoined(t, race, key, []byte("conflicting advancement or WAL proof"))
		rival, err := NewRepository(race)
		if err != nil {
			t.Fatal(err)
		}
		if err := rival.ConfirmInterruptedPostgresReplicationEnableCandidateDelivery(ctx, scope, nil); err == nil {
			t.Fatalf("pre-promotion compare survived change to %s", key)
		}
		if _, err := rival.ReadInterruptedPostgresReplicationEnableCandidate(
			ctx,
			ref,
			race.revision,
			actor,
			at,
		); err == nil {
			t.Fatalf("pre-promotion scope reopened despite change to %s", key)
		}
	}
	session := []keyvalue.Condition{{Key: sessionKey, ModRevision: currentSession}}
	if _, _, err := repository.AdmitInterruptedPostgresReplicationEnableCandidate(
		ctx,
		ref,
		store.revision,
		actor,
		[]keyvalue.Condition{
			{Key: sessionKey, ModRevision: expiredSession},
		},
		scope,
		report.Observation,
		report.ScopeSHA256,
		at,
	); err == nil {
		t.Fatal("a stale session admitted EnableCandidate")
	}
	revision, evidence, err := repository.AdmitInterruptedPostgresReplicationEnableCandidate(ctx, ref,
		store.revision, actor, session, scope, report.Observation, report.ScopeSHA256, at)
	if err != nil || revision <= scope.ReplayRevision ||
		store.at(postgresReplicationPrivatePromotionKey(ref.WorkID), revision) != nil {
		t.Fatalf("expected only the durable EnableCandidate parent: %v", err)
	}
	markFixtureFirstVersion(store, GrantKey(ref.WorkID, 4))
	markFixtureFirstVersion(store, postgresReplicationRecoveredEnableKey(ref.WorkID))
	if continueRecovery {
		verifyInterruptedPrivatePromotion(t, store, ref, actor, false, true)
	} else {
		promotion, err := repository.ReadInterruptedPostgresReplicationPrivatePromotion(ctx, ref, revision, actor,
			at.Add(time.Minute))
		if err != nil || promotion.EnableRevision != revision || promotion.BeforeEnable == nil ||
			promotion.Grant.Revision != 0 || promotion.Intent.Effect != scope.Enable {
			t.Fatalf("recovered EnableCandidate did not reopen exact private promotion authority: %v", err)
		}
	}
	loaded, err = repository.load(ctx, ref, revision)
	if err != nil || loaded.view.Checkpoint.Record.Sequence != 7 || loaded.state.Cutover.Pending == nil ||
		*loaded.state.Cutover.Pending != scope.Enable {
		t.Fatalf("EnableCandidate checkpoint did not reopen: %v", err)
	}
	if _, _, err := repository.ReplayInterruptedPostgresReplicationEnableCandidate(
		ctx,
		ref,
		store.revision,
		actor,
		session,
		scope.Enable,
		report.Observation,
		"different scope",
		at.Add(time.Second),
	); err == nil {
		t.Fatal("different pre-promotion scope replayed the acknowledgment")
	}
	replayed, ack, err := repository.ReplayInterruptedPostgresReplicationEnableCandidate(
		ctx,
		ref,
		store.revision,
		actor,
		session,
		scope.Enable,
		report.Observation,
		report.ScopeSHA256,
		at.Add(time.Second),
	)
	if err != nil || replayed != revision || ack != evidence || store.revision != revision {
		t.Fatalf("pre-promotion acknowledgment did not replay read-only: %v", err)
	}
	reply, err := executionplan.EncodePostgresReplicationBridgeRetirementReply(
		request,
		executionplan.PostgresReplicationBridgeRetirementResult{
			BeforeEnable: &report,
			Revision:     revision,
			Evidence:     evidence,
		},
	)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := executionplan.OpenPostgresReplicationBridgeRetirementReply(reply, request, actor); err != nil {
		t.Fatal(err)
	}
}

func verifyInterruptedEnableHistoryWire(
	t *testing.T,
	scope InterruptedPostgresReplicationEnableCandidate,
	at time.Time,
) (*agentpb.BackingChangePostgresReplicationBridgeRetirementRequest, executionplan.PostgresReplicationBeforeEnableReport) {
	t.Helper()
	wire := writerFenceTestWire(scope.WriterFence)
	wire.Cutover = scope.Stage
	wire.WriterFenceRecovery.VerifyFinalData = &executionplan.PostgresReplicationVerifyFinalDataRecoveryScope{
		Cutoff:         scope.Cutoff.Cutoff,
		CutoffRevision: scope.CutoffRevision,
		CutoffEvidence: scope.CutoffEvidence,
		GrantRevision:  scope.GrantRevision,
		GrantEvidence:  scope.GrantEvidence,
		RecoveryDrain:  scope.WriterFence.RecoveryDrainGrant,
		BeforeEnable: &executionplan.PostgresReplicationBeforeEnableScope{
			Replay: scope.Replay.Proof, ReplayReceipt: scope.ReplayReceipt, ReplayRevision: scope.ReplayRevision,
			ReplayRecordedAt: scope.ReplayRecordedAt, Enable: scope.Enable,
		},
	}
	delivery, err := executionplan.EncodePostgresReplicationBridgeRetirementDelivery(wire)
	if err != nil {
		t.Fatalf("native pre-promotion scope failed exact Agent delivery: %v", err)
	}
	candidate, err := change.OpenPostgresReplicationReplayCandidate(
		scope.WriterFence.Plan,
		scope.Stage,
		scope.Replay.Reference,
		scope.Replay.Proof,
		scope.Cutoff.Cutoff,
	)
	if err != nil {
		t.Fatal(err)
	}
	report := change.PostgresReplicationPrePromotionObservation{PriorRevision: scope.ReplayRevision,
		PriorEvidence: scope.ReplayEvidence, Replay: candidate.Replay, ObservedAt: at}
	request, err := executionplan.EncodePostgresReplicationBeforeEnableRequest(delivery.GetScope(), report)
	if err != nil {
		t.Fatal(err)
	}
	opened, proof, err := executionplan.DecodePostgresReplicationBeforeEnableRequest(
		request,
		scope.WriterFence.Replacement,
	)
	if err != nil || opened.WriterFenceRecovery.VerifyFinalData.BeforeEnable.Enable != scope.Enable ||
		proof.Observation != report {
		t.Fatalf("Agent readback did not bind the exact native pre-promotion scope: %v", err)
	}
	return request, proof
}
