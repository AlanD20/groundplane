package backingchange

import (
	"maps"
	"strings"
	"testing"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

// BAK-24: Losing an Agent after the cutoff must resume final standby
// verification without opening another cutoff, writer fence or promotion.
func verifyInterruptedPostgresReplay(t *testing.T, original *mvccStore, ref AttemptRef,
	admissionExists, continueRecovery bool,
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
	actor := ref.Executor
	actor.AgentID, actor.Generation = ids.New(ids.KindAgent), actor.Generation+3
	installPostgresReplicationInterruptionReplacement(t, store, actor)
	at := loaded.view.Attempt.Attempt.Deadline.Add(2 * time.Minute)
	if previous := loaded.view.Checkpoint.Record.RecordedAt.Add(time.Minute); previous.After(at) {
		at = previous
	}
	scope, err := repository.ReadInterruptedPostgresReplicationReplay(ctx, ref, store.revision, actor, at)
	if err != nil || (scope.GrantRevision > 0) != admissionExists ||
		scope.CutoffRevision <= scope.WriterFence.FenceRevision ||
		scope.CutoffEvidence != scope.Stage.Pending.FinalCommit ||
		scope.Stage.Pending.Step != change.VerifyFinalData ||
		scope.WriterFence.Replacement != actor ||
		scope.WriterFence.StandbyCreate.Revision <= 0 {
		t.Fatalf("replacement lost exact final-data authority: %v", err)
	}
	if drain := scope.WriterFence.RecoveryDrainGrant; drain != nil &&
		(!drain.Replay || drain.Actor.Generation >= actor.Generation) {
		t.Fatal("final readback acquired a fresh or different historical drain grant")
	}
	sessionKey := "/test/interrupted-postgres-replay-session"
	previousSession := putRollbackJoined(t, store, sessionKey, []byte("old session"))
	currentSession := putRollbackJoined(t, store, sessionKey, []byte("current session"))
	session := []keyvalue.Condition{{Key: sessionKey, ModRevision: currentSession}}
	stale := []keyvalue.Condition{{Key: sessionKey, ModRevision: previousSession}}
	if !admissionExists {
		if err := repository.ConfirmInterruptedPostgresReplicationReplayDelivery(ctx, scope, session); err == nil {
			t.Fatal("an absent VerifyFinalData parent delivered a host probe")
		}
		grant, err := repository.PrepareInterruptedPostgresReplicationReplayGrant(ctx, ref, store.revision, actor, at)
		if err != nil || len(grant.Change.Mutations) != 3 || grant.ReplayRevision != 0 {
			t.Fatalf("only read-only parent should have been prepared: %v", err)
		}
		rejected := grant
		rejected.Change.Mutations = keyvalue.CloneMutations(grant.Change.Mutations)
		if _, err := repository.CommitInterruptedPostgresReplicationReplayGrant(ctx, rejected, stale); err == nil {
			t.Fatal("a stale session admitted the final read-only grant")
		}
		if _, err := repository.CommitInterruptedPostgresReplicationReplayGrant(ctx, grant, session); err != nil {
			t.Fatal(err)
		}
		markFixtureFirstVersion(store, GrantKey(ref.WorkID, 3))
	}
	scope, err = repository.ReadInterruptedPostgresReplicationReplay(ctx, ref, store.revision, actor, at)
	if err != nil || scope.GrantRevision <= scope.CutoffRevision {
		t.Fatalf("final replay grant did not reopen: %v", err)
	}
	grant, err := repository.PrepareInterruptedPostgresReplicationReplayGrant(ctx, ref, store.revision, actor, at)
	if err != nil || grant.ReplayRevision != scope.GrantRevision || len(grant.Change.Mutations) != 0 {
		t.Fatalf("lookup manufactured another final-data grant: %v", err)
	}
	if rev, err := repository.CommitInterruptedPostgresReplicationReplayGrant(
		ctx,
		grant,
		session,
	); err != nil ||
		rev != scope.GrantRevision {
		t.Fatalf("exact grant did not replay read-only: %v", err)
	}
	if err := repository.ConfirmInterruptedPostgresReplicationReplayDelivery(ctx, scope, session); err != nil {
		t.Fatal(err)
	}
	standby := scope.WriterFence.Standby
	proof, proofRef, err := change.VerifyPostgresReplicationReplay(
		scope.WriterFence.Plan,
		scope.Stage,
		scope.Stage.Plan.ID,
		scope.Cutoff.Cutoff,
		change.PostgresReplicationCandidate{Runtime: standby.Receipt.Observed,
			StreamingFrom: scope.Stage.Receipts[1].Observed, Replay: standby.Standby.Observation.Replay},
	)
	if err != nil {
		t.Fatal(err)
	}
	report := change.PostgresReplicationVerifyFinalDataRecoveryProof{Proof: proof, Reference: proofRef, ObservedAt: at,
		PriorRevision: scope.CutoffRevision, PriorEvidence: scope.CutoffEvidence, ScopeSHA256: strings.Repeat("1", 64)}
	request, report := recoverFinalDataTestRequest(t, scope, report)
	bad := report
	bad.PriorRevision++
	if _, err := repository.PrepareInterruptedPostgresReplicationReplay(
		ctx,
		ref,
		store.revision,
		actor,
		bad,
		at,
	); err == nil {
		t.Fatal("standby replay accepted a different WAL cutoff")
	}
	prepared, err := repository.PrepareInterruptedPostgresReplicationReplay(ctx, ref, store.revision, actor, report, at)
	if err != nil || len(prepared.Change.Mutations) != 4 {
		t.Fatalf("final standby proof did not prepare one atomic receipt: %v", err)
	}
	race := &mvccStore{records: maps.Clone(store.records), revision: store.revision}
	replacement := actor
	replacement.AgentID, replacement.Generation = ids.New(ids.KindAgent), actor.Generation+1
	installPostgresReplicationInterruptionReplacement(t, race, replacement)
	rival, err := NewRepository(&protectedPostgresCleanupStore{mvccStore: race})
	if err != nil {
		t.Fatal(err)
	}
	competing := prepared
	competing.Change.Mutations = keyvalue.CloneMutations(prepared.Change.Mutations)
	if _, err := rival.CommitInterruptedPostgresReplicationReplay(ctx, competing, session); err == nil {
		t.Fatal("a stale replacement acknowledged the standby replay")
	}
	accepted, err := repository.CommitInterruptedPostgresReplicationReplay(ctx, prepared, session)
	if err != nil || accepted <= scope.GrantRevision {
		t.Fatalf("standby replay failed exact fenced commit: %v", err)
	}
	reply, err := executionplan.EncodePostgresReplicationBridgeRetirementReply(
		request,
		executionplan.PostgresReplicationBridgeRetirementResult{
			VerifyFinalDataRecoveryProof: &report,
			Revision:                     accepted,
			Evidence:                     proofRef,
		},
	)
	if err != nil {
		t.Fatal(err)
	}
	opened, err := executionplan.OpenPostgresReplicationBridgeRetirementReply(reply, request, actor)
	if err != nil || opened.VerifyFinalDataRecoveryProof == nil || !opened.VerifyFinalDataRecoveryProof.Equal(report) ||
		opened.Revision != accepted || opened.Evidence != proofRef {
		t.Fatalf("wire lost the exact standby acknowledgement: %v", err)
	}
	markFixtureFirstVersion(store, ReceiptKey(ref.WorkID, 3))
	markFixtureFirstVersion(store, postgresReplicationReplayKey(ref.WorkID))
	loaded, err = repository.load(ctx, ref, store.revision)
	if err != nil || loaded.state.Cutover.Pending != nil || len(loaded.state.Cutover.Receipts) != 3 ||
		loaded.state.Cutover.Receipts[2] != prepared.Receipt || loaded.view.Checkpoint.Record.Sequence != 6 ||
		store.at(GrantKey(ref.WorkID, 4), store.revision) != nil {
		t.Fatalf("standby replay advanced further than VerifyFinalData: %v", err)
	}
	late := at.Add(time.Hour)
	bad = report
	bad.ScopeSHA256 = strings.Repeat("2", 64)
	if _, err := repository.PrepareInterruptedPostgresReplicationReplay(
		ctx,
		ref,
		store.revision,
		actor,
		bad,
		late,
	); err == nil {
		t.Fatal("changed authenticated scope overwrote the replay receipt")
	}
	ack, err := repository.PrepareInterruptedPostgresReplicationReplay(ctx, ref, store.revision, actor, report, late)
	if err != nil || ack.ReplayRevision != accepted || ack.Evidence != proofRef || len(ack.Change.Mutations) != 0 {
		t.Fatalf("lost ACK did not reopen the exact standby receipt: %v", err)
	}
	ack.Report.Proof[0] ^= 0x01
	if _, err := repository.CommitInterruptedPostgresReplicationReplay(ctx, ack, session); err == nil {
		t.Fatal("mutating returned proof also changed the immutable acknowledgement seal")
	}
	ack, err = repository.PrepareInterruptedPostgresReplicationReplay(ctx, ref, store.revision, actor, report, late)
	if err != nil {
		t.Fatal(err)
	}
	if rev, err := repository.CommitInterruptedPostgresReplicationReplay(
		ctx,
		ack,
		session,
	); err != nil ||
		rev != accepted {
		t.Fatalf("exact standby ACK did not replay read-only: %v", err)
	}
	ordinary, err := repository.PreparePostgresReplicationReplay(
		ctx,
		ref,
		store.revision,
		scope.WriterFence.FenceRevision,
		scope.GrantRevision,
		nil,
		late,
	)
	if err != nil || ordinary.ReplayRevision != accepted || ordinary.Evidence != proofRef ||
		len(ordinary.Change.Mutations) > 0 {
		t.Fatalf("next native stage could not open recovered standby replay: %v", err)
	}
	if continueRecovery {
		verifyInterruptedPostgresEnableHistory(t, store, ref, actor, true)
		return
	}
	enable, err := repository.ReadInterruptedPostgresReplicationEnableCandidate(ctx, ref, store.revision, actor, late)
	if err != nil || enable.ReplayRevision != accepted || enable.ReplayEvidence != proofRef ||
		enable.Enable.Step != change.EnableCandidate {
		t.Fatalf("recovered final data did not reopen exact EnableCandidate authority: %v", err)
	}
}

func recoverFinalDataTestRequest(
	t *testing.T,
	scope InterruptedPostgresReplicationReplay,
	report change.PostgresReplicationVerifyFinalDataRecoveryProof,
) (*agentpb.BackingChangePostgresReplicationBridgeRetirementRequest, change.PostgresReplicationVerifyFinalDataRecoveryProof) {
	t.Helper()
	wire := writerFenceTestWire(scope.WriterFence)
	wire.Cutover = scope.Stage
	wire.WriterFenceRecovery.VerifyFinalData = &executionplan.PostgresReplicationVerifyFinalDataRecoveryScope{
		Cutoff: scope.Cutoff.Cutoff, CutoffRevision: scope.CutoffRevision, CutoffEvidence: scope.CutoffEvidence,
		GrantRevision: scope.GrantRevision, GrantEvidence: scope.GrantEvidence, GrantRecordedAt: scope.GrantRecordedAt,
		RecoveryDrain: scope.WriterFence.RecoveryDrainGrant,
	}
	delivery, err := executionplan.EncodePostgresReplicationBridgeRetirementDelivery(wire)
	if err != nil {
		t.Fatalf("native final-data scope could not be sent over the Agent channel: %v", err)
	}
	request, err := executionplan.EncodePostgresReplicationVerifyFinalDataRecoveryRequest(delivery.GetScope(), report)
	if err != nil {
		t.Fatal(err)
	}
	decoded, opened, err := executionplan.DecodePostgresReplicationVerifyFinalDataRecoveryRequest(
		request,
		scope.WriterFence.Replacement,
	)
	if err != nil || decoded.WriterFenceRecovery.VerifyFinalData.GrantRevision != scope.GrantRevision ||
		decoded.WriterFenceRecovery.VerifyFinalData.CutoffEvidence != scope.CutoffEvidence {
		t.Fatalf("Agent final-data request changed native cutoff or grant authority: %v", err)
	}
	return request, opened
}
