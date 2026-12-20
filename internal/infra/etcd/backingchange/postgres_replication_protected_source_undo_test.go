package backingchange

import (
	"maps"
	"testing"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
)

func verifyInterruptedPostgresReplicationProtectedSourceUndo(
	t *testing.T,
	source *mvccStore,
	ref AttemptRef,
	actor workexecution.Identity,
	at time.Time,
	observationRevision int64,
	observation change.PostgresReplicationProtectedSourceRecoveryObservation,
) {
	t.Helper()
	ctx := t.Context()
	store := &mvccStore{records: maps.Clone(source.records), revision: source.revision}
	repository, err := NewRepository(store)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := repository.PrepareInterruptedPostgresReplicationProtectedSourceUndo(
		ctx, ref, store.revision, actor, observationRevision-1, at); err == nil {
		t.Fatal("file restoration accepted a different observation")
	}
	prepare := func() PreparedInterruptedPostgresReplicationProtectedSourceUndo {
		t.Helper()
		result, err := repository.PrepareInterruptedPostgresReplicationProtectedSourceUndo(
			ctx, ref, store.revision, actor, observationRevision, at)
		if err != nil {
			t.Fatal(err)
		}
		return result
	}
	grant, racing := prepare(), prepare()
	undoRevision := commitPostgresStandbyHandoffFixture(t, store, ref, actor, grant.Change, observationRevision)
	markFixtureFirstVersion(store, postgresReplicationProtectedSourceUndoKey(ref.WorkID))
	if result, err := store.Transact(ctx, racing.Change.Conditions, racing.Change.Mutations); err != nil ||
		result.Succeeded {
		t.Fatalf("two file exchanges acquired authorization: %v", err)
	}
	replay := prepare()
	if replay.ReplayRevision != undoRevision || !replay.Grant.Replay || replay.Evidence != grant.Evidence ||
		len(replay.Change.Mutations) != 0 {
		t.Fatal("authorized restoration replay granted another exchange")
	}
	replacement := actor
	replacement.AgentID, replacement.Generation = ids.New(ids.KindAgent), actor.Generation+1
	installPostgresReplicationInterruptionReplacement(t, store, replacement)
	if _, err := repository.ReadInterruptedPostgresReplicationProtectedSourceUndo(
		ctx, ref, store.revision, replacement, grant.Grant.ExpiresAt.Add(-time.Second)); err == nil {
		t.Fatal("replacement acquired source inspection before prior mutation authority expired")
	}
	at = grant.Grant.ExpiresAt.Add(time.Second)
	replayScope, err := repository.ReadInterruptedPostgresReplicationProtectedSourceUndo(
		ctx, ref, store.revision, replacement, at)
	if err != nil || !replayScope.Undo.Replay || replayScope.Undo.Actor != actor ||
		replayScope.Undo.Revision != undoRevision || replayScope.Undo.Observation != observation ||
		replayScope.UndoObservationEvidence.Validate() != nil {
		t.Fatalf("replacement lost original file restoration authority after expiry: %v", err)
	}
	observation.ObservedAt = at
	if _, err := repository.PrepareInterruptedPostgresReplicationProtectedSourceObservation(
		ctx, ref, store.revision, replacement, observation, at); err == nil {
		t.Fatal("unwitnessed file restoration allowed a competing observation")
	}
	files := observation.Files
	restored := change.PostgresReplicationProtectedSourceFilesRestored{
		UndoRevision: undoRevision, Actor: replacement, ActiveHBA: files.HBA.Prior, ActiveAuto: files.Auto.Prior,
		Journal: files.Journal, TLSFiles: files.TLSFiles, ObservedAt: at,
	}
	if files.State == change.PostgresReplicationSourcePublished {
		verifyInterruptedPostgresReplicationProtectedSourceContinuations(
			t,
			store,
			ref,
			replacement,
			replayScope.Undo,
			restored,
			at,
		)
	}
	bad := restored
	bad.ActiveAuto.Inode++
	if _, err := repository.PrepareInterruptedPostgresReplicationProtectedSourceFilesRestored(
		ctx, ref, store.revision, replacement, bad, at); err == nil {
		t.Fatal("foreign auto.conf inode satisfied restoration receipt")
	}
	prepared, err := repository.PrepareInterruptedPostgresReplicationProtectedSourceFilesRestored(
		ctx, ref, store.revision, replacement, restored, at)
	if err != nil || len(prepared.Change.Mutations) != 1 ||
		prepared.Change.Mutations[0].Key != postgresReplicationProtectedSourceFilesRestoredKey(ref.WorkID) {
		t.Fatalf("file receipt claimed other effects or failed: %v", err)
	}
	receiptRevision := commitPostgresStandbyHandoffFixture(t, store, ref, replacement, prepared.Change, undoRevision)
	markFixtureFirstVersion(store, postgresReplicationProtectedSourceFilesRestoredKey(ref.WorkID))
	receipt, err := repository.PrepareInterruptedPostgresReplicationProtectedSourceFilesRestored(
		ctx, ref, store.revision, replacement, restored, at.Add(time.Hour))
	if err != nil || len(receipt.Change.Mutations) != 0 || receipt.ReplayRevision != receiptRevision ||
		receipt.Evidence != prepared.Evidence {
		t.Fatalf("stored source file restoration receipt failed exact replay: %v", err)
	}
	if _, err := repository.ReadInterruptedPostgresReplicationSeed(ctx, ref, store.revision, replacement, at); err == nil {
		t.Fatal("file-only restoration unlocked Seed cleanup")
	}
	loaded, err := repository.load(ctx, ref, store.revision)
	if err != nil || loaded.view.Attempt.Attempt.FinishedAt != nil || !loaded.view.ActiveAttempt {
		t.Fatalf("file-only restoration released Work: %v", err)
	}
	verifyInterruptedPostgresReplicationProtectedSourceSQL(t, store, ref, replacement, at)
}
