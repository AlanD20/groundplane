package backingchange

import (
	"maps"
	"testing"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
)

func verifyInterruptedPostgresReplicationProtectedSourceContinuations(
	t *testing.T,
	source *mvccStore,
	ref AttemptRef,
	actor workexecution.Identity,
	undo change.PostgresReplicationProtectedSourceFileUndoGrant,
	restored change.PostgresReplicationProtectedSourceFilesRestored,
	at time.Time,
) {
	t.Helper()
	ctx := t.Context()
	store := &mvccStore{records: maps.Clone(source.records), revision: source.revision}
	repository, err := NewRepository(store)
	if err != nil {
		t.Fatal(err)
	}
	observed := change.PostgresReplicationProtectedSourceFileUndoObservation{
		UndoRevision: undo.Revision, Actor: actor, Files: undo.Observation.Files, ObservedAt: at,
		Marker:   change.PostgresStorageIdentity{Device: undo.Observation.Files.Journal.Device, Inode: 200},
		MarkedAt: undo.AdmittedAt.Add(time.Second),
	}
	observed.Files.State = change.PostgresReplicationSourceHBAActive
	commitRound := func(previous change.PostgresReplicationProtectedSourceContinueUndoGrant) (change.PostgresReplicationProtectedSourceContinueUndoGrant, workexecution.Input) {
		t.Helper()
		if previous.Revision != 0 {
			early := observed
			early.ObservedAt = previous.ExpiresAt.Add(-time.Second)
			if _, err := repository.PrepareInterruptedPostgresReplicationProtectedSourceUndoObservation(
				ctx, ref, store.revision, actor, early, early.ObservedAt); err == nil {
				t.Fatal("continuation examined files during an existing dispatch window")
			}
		}
		pending, err := repository.PrepareInterruptedPostgresReplicationProtectedSourceUndoObservation(
			ctx, ref, store.revision, actor, observed, observed.ObservedAt)
		if err != nil {
			t.Fatal(err)
		}
		observationRevision := commitPostgresStandbyHandoffFixture(
			t,
			store,
			ref,
			actor,
			pending.Change,
			max(undo.Revision, previous.Revision),
		)
		markFixtureFirstVersion(
			store,
			postgresReplicationProtectedSourceUndoPartialObservationKey(ref.WorkID, observed.PreviousRevision, actor),
		)
		grant, err := repository.PrepareInterruptedPostgresReplicationProtectedSourceUndoContinuation(
			ctx, ref, store.revision, actor, observationRevision, observed.ObservedAt)
		if err != nil || len(grant.Change.Mutations) != 2 || grant.Grant.Replay {
			t.Fatalf("exact continuation was not freshly authorized: %v", err)
		}
		grantRevision := commitPostgresStandbyHandoffFixture(t, store, ref, actor, grant.Change, observationRevision)
		markFixtureFirstVersion(
			store,
			postgresReplicationProtectedSourceContinuationKey(ref.WorkID, observed.PreviousRevision),
		)
		if result, err := store.Transact(ctx, grant.Change.Conditions, grant.Change.Mutations); err != nil ||
			result.Succeeded {
			t.Fatalf("same continuation CAS granted another exchange: %v", err)
		}
		scope, err := repository.ReadInterruptedPostgresReplicationProtectedSourceUndoContinuation(
			ctx, ref, store.revision, actor, observed.ObservedAt)
		if err != nil || scope.Continuation.Revision != grantRevision || scope.Continuation.Observation != observed ||
			scope.ContinuationObservationEvidence != pending.Evidence || scope.PreviousContinuation != previous {
			t.Fatalf("continuation history lost its observed inode custody: %v", err)
		}
		replayed, err := repository.PrepareInterruptedPostgresReplicationProtectedSourceUndoContinuation(
			ctx, ref, store.revision, actor, observationRevision, observed.ObservedAt)
		if err != nil || replayed.ReplayRevision != grantRevision || len(replayed.Change.Mutations) != 0 ||
			!replayed.Grant.Replay {
			t.Fatalf("continuation replay dispatched effects: %v", err)
		}
		return scope.Continuation, scope.ContinuationEvidence
	}
	first, firstEvidence := commitRound(change.PostgresReplicationProtectedSourceContinueUndoGrant{})
	actor.AgentID, actor.Generation = ids.New(ids.KindAgent), actor.Generation+1
	installPostgresReplicationInterruptionReplacement(t, store, actor)
	observed.Actor, restored.Actor = actor, actor
	observed.PreviousRevision, observed.ObservedAt = first.Revision, first.ExpiresAt.Add(time.Second)
	observed.Marker, observed.MarkedAt = change.PostgresStorageIdentity{}, time.Time{}
	second, secondEvidence := commitRound(first)
	scope, err := repository.ReadInterruptedPostgresReplicationProtectedSourceUndoContinuation(
		ctx,
		ref,
		store.revision,
		actor,
		observed.ObservedAt,
	)
	if err != nil || scope.PreviousContinuationEvidence != firstEvidence ||
		scope.ContinuationEvidence != secondEvidence {
		t.Fatalf("second interruption lost predecessor evidence: %v", err)
	}
	observed.PreviousRevision, observed.ObservedAt = second.Revision, second.ExpiresAt.Add(time.Second)
	observed.Files.State = change.PostgresReplicationSourceStaged
	observed.Marker = change.PostgresStorageIdentity{Device: undo.Observation.Files.Journal.Device, Inode: 201}
	observed.MarkedAt = second.AdmittedAt.Add(time.Second)
	third, _ := commitRound(second)
	restored.ObservedAt, restored.ContinuationRevision = observed.ObservedAt.Add(time.Second), first.Revision
	if _, err := repository.PrepareInterruptedPostgresReplicationProtectedSourceFilesRestored(
		ctx, ref, store.revision, actor, restored, restored.ObservedAt); err == nil {
		t.Fatal("superseded continuation satisfied final restoration")
	}
	restored.ContinuationRevision = third.Revision
	receipt, err := repository.PrepareInterruptedPostgresReplicationProtectedSourceFilesRestored(
		ctx, ref, store.revision, actor, restored, restored.ObservedAt)
	if err != nil || len(receipt.Change.Mutations) != 1 {
		t.Fatalf("zero-move continuation did not record file-only restoration: %v", err)
	}
	receiptRevision := store.commit(t, receipt.Change)
	markFixtureFirstVersion(store, postgresReplicationProtectedSourceFilesRestoredKey(ref.WorkID))
	replayed, err := repository.PrepareInterruptedPostgresReplicationProtectedSourceFilesRestored(
		ctx, ref, store.revision, actor, restored, restored.ObservedAt.Add(time.Hour))
	if err != nil || replayed.ReplayRevision != receiptRevision || replayed.Evidence != receipt.Evidence ||
		len(replayed.Change.Mutations) != 0 {
		t.Fatalf("continued file restoration receipt did not replay immutably: %v", err)
	}
}
