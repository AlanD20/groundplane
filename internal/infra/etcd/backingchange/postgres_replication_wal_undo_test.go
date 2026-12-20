package backingchange

import (
	"testing"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

func verifyInterruptedWALUndo(
	t *testing.T,
	store *mvccStore,
	repo *Repository,
	ref AttemptRef,
	actor workexecution.Identity,
	observed change.PostgresReplicationWALRecoveryObservation,
	at time.Time,
	bridge *change.PostgresReplicationPrivateBridgeRetirementObservation,
) {
	t.Helper()
	ctx := t.Context()
	prepared, err := repo.PrepareInterruptedPostgresReplicationWALObservation(
		ctx,
		ref,
		store.revision,
		actor,
		observed,
		at,
	)
	if err != nil {
		t.Fatal(err)
	}
	observation := store.commit(t, prepared.Change)
	markFixtureFirstVersion(store, postgresReplicationWALRecoveryObservationKey(ref.WorkID, actor))
	if _, err := repo.PrepareInterruptedPostgresReplicationWALUndo(ctx, ref, store.revision, actor, observation-1, at); err == nil {
		t.Fatal("an unrelated observation admitted undo")
	}
	admit, err := repo.PrepareInterruptedPostgresReplicationWALUndo(ctx, ref, store.revision, actor, observation, at)
	if err != nil || admit.Grant.Replay || len(admit.Change.Mutations) != 1 {
		t.Fatalf("exact grant not admitted: %v", err)
	}
	undoRevision := store.commit(t, admit.Change)
	markFixtureFirstVersion(store, postgresReplicationWALUndoKey(ref.WorkID))
	if err := repo.ConfirmGrantReplay(ctx, admit.Change.Conditions); err == nil {
		t.Fatal("initial undo grant compares still admitted a second mutation")
	}
	next := workexecution.Identity{
		Executor:   actor.Executor,
		HostID:     actor.HostID,
		AgentID:    ids.New(ids.KindAgent),
		Generation: actor.Generation + 1,
	}
	installPostgresReplicationInterruptionReplacement(t, store, next)
	if _, err := repo.ReadInterruptedPostgresReplicationWALUndo(ctx, ref, store.revision, next, at); err == nil {
		t.Fatal("replacement reopened an unexpired prior undo grant")
	}
	later := admit.Grant.ExpiresAt.Add(time.Second)
	replay, err := repo.PrepareInterruptedPostgresReplicationWALUndo(ctx, ref, store.revision, next, observation, later)
	if err != nil || !replay.Grant.Replay || replay.ReplayRevision != undoRevision ||
		replay.Evidence != admit.Evidence ||
		len(replay.Change.Mutations) != 0 {
		t.Fatalf("replacement did not reopen exact prior grant read-only: %v", err)
	}
	if _, err := repo.PrepareInterruptedPostgresReplicationWALObservation(ctx, ref, store.revision, next, observed, later); err == nil {
		t.Fatal("an in-progress undo allowed a new WAL observation")
	}
	assertPostgresReplicationBridgeReservation(t, store, ref.WorkID, true)
	restored := change.PostgresReplicationWALRestored{
		UndoRevision:   undoRevision,
		Actor:          next,
		ActiveFile:     observed.Custody.PriorFile,
		Source:         observed.Source,
		ConfigLoadedAt: at.Add(time.Second),
		ObservedAt:     later,
	}
	wrong := restored
	wrong.ActiveFile = observed.Custody.NextFile
	if _, err := repo.PrepareInterruptedPostgresReplicationWALRestored(ctx, ref, store.revision, next, wrong, later); err == nil {
		t.Fatal("a substituted file admitted settlement")
	}
	settlementRepository, bounded := protectedCleanupTestRepository(t, store, ref)
	settled, err := settlementRepository.PrepareInterruptedPostgresReplicationWALRestored(
		ctx,
		ref,
		store.revision,
		next,
		restored,
		later,
	)
	if err != nil || settled.Evidence.Validate() != nil || settled.Restored != restored {
		t.Fatalf("exact WAL restoration did not settle: %v", err)
	}
	var receipt int64
	if settled.Scope.ProtectedSourceTLSRetiredRevision > 0 {
		receipt, err = settlementRepository.CommitInterruptedPostgresReplicationWALRestored(ctx, settled, nil)
		if err != nil {
			t.Fatal(err)
		}
		verifyProtectedCleanupTransactionArms(t, bounded)
	} else {
		receipt = store.commit(t, settled.Change)
	}
	markFixtureFirstVersion(store, postgresReplicationWALRestoredKey(ref.WorkID))
	assertPostgresReplicationBridgeReservation(t, store, ref.WorkID, false)
	loaded, err := repo.load(ctx, ref, store.revision)
	if err != nil || loaded.view.Work.Item.Item.Phase != workexecution.Settled ||
		loaded.view.Attempt.Attempt.Result == nil ||
		*loaded.view.Attempt.Attempt.Result != settled.Evidence {
		t.Fatalf("WAL receipt and terminal Work did not commit together: %v", err)
	}
	if result, err := repo.prepareInterruptedPostgresReplicationPreparationFinish(ctx, ref, loaded); err != nil ||
		len(result.Mutations) != 0 {
		t.Fatalf("terminal finish did not accept the saved WAL receipt: %v", err)
	}
	ack, err := repo.PrepareInterruptedPostgresReplicationWALRestored(ctx, ref, store.revision, next, restored, later)
	if err != nil || ack.ReplayRevision != receipt || ack.Restored != restored || ack.Evidence != settled.Evidence ||
		len(ack.Change.Mutations) != 0 {
		t.Fatalf("lost ACK did not replay the exact terminal receipt: %v", err)
	}
	if ack.Scope.ProtectedSourceTLSRetiredRevision > 0 {
		if revision, replayErr := settlementRepository.CommitInterruptedPostgresReplicationWALRestored(ctx, ack, nil); replayErr != nil ||
			revision != receipt {
			t.Fatalf("protected terminal receipt compares did not reopen: %v", replayErr)
		}
	} else if err := repo.ConfirmGrantReplay(ctx, ack.Change.Conditions); err != nil {
		t.Fatalf("terminal receipt compares did not reopen: %v", err)
	}
	for _, claim := range loaded.view.Work.Item.Item.Claims {
		if store.at(workqueue.ClaimKey(claim), store.revision) != nil {
			t.Fatalf("retained Work claim after WAL restoration: %v", claim)
		}
	}
	if store.at(postgresReplicationBridgeSettlementKey(ref.WorkID), store.revision) != nil {
		t.Fatal("WAL settlement fabricated a separate terminal bridge receipt")
	}
	if bridge != nil {
		bridgeAck, err := repo.PrepareInterruptedPostgresReplicationBridgeSettlement(
			ctx,
			ref,
			store.revision,
			next,
			bridge,
			later,
		)
		if err != nil || len(bridgeAck.Change.Mutations) != 0 ||
			bridgeAck.ReceiptRevision != settled.Scope.BridgeRetiredRevision ||
			bridgeAck.Evidence != settled.Scope.BridgeRetiredEvidence ||
			bridgeAck.Observation != *bridge {
			t.Fatalf("the terminal bridge receipt did not replay after WAL settlement: %v", err)
		}
		if bridgeAck.ProtectedSourceTLSRetiredRevision > 0 {
			if revision, replayErr := settlementRepository.CommitInterruptedPostgresReplicationBridgeSettlement(ctx, bridgeAck, nil); replayErr != nil ||
				revision != bridgeAck.ReplayRevision {
				t.Fatalf("protected terminal bridge receipt compares did not reopen: %v", replayErr)
			}
		} else if err := repo.ConfirmGrantReplay(ctx, bridgeAck.Change.Conditions); err != nil {
			t.Fatalf("terminal bridge receipt compares did not reopen: %v", err)
		}
	}
	if bridge != nil {
		latest := next
		latest.AgentID, latest.Generation = ids.New(ids.KindAgent), next.Generation+1
		installPostgresReplicationInterruptionReplacement(t, store, latest)
		bridgeAck, err := repo.PrepareInterruptedPostgresReplicationBridgeSettlement(
			ctx,
			ref,
			store.revision,
			latest,
			nil,
			later,
		)
		if err != nil || len(bridgeAck.Change.Mutations) != 0 ||
			bridgeAck.ReceiptRevision != settled.Scope.BridgeRetiredRevision ||
			bridgeAck.Evidence != settled.Scope.BridgeRetiredEvidence ||
			bridgeAck.Observation != *bridge {
			t.Fatalf("another Agent could not recover the bridge receipt after terminal WAL settlement: %v", err)
		}
	}
	store.commit(
		t,
		workqueue.Change{
			Mutations: []keyvalue.Mutation{{Type: keyvalue.MutationDelete, Key: workqueue.ExecutorKey(next)}},
		},
	)
	loaded, err = repo.load(ctx, ref, store.revision)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := repo.prepareInterruptedPostgresReplicationPreparationFinish(ctx, ref, loaded); err != nil {
		t.Fatalf("the exact terminal proof depended on the live executor row: %v", err)
	}
	if _, err := repo.PrepareInterruptedPostgresReplicationWALRestored(ctx, ref, store.revision, next, restored, later); err == nil {
		t.Fatal("the terminal receipt ACK reopened for an unregistered replacement")
	}
}
