package backingchange

import (
	"context"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

const postgresReplicationProtectedSourceUndoKind = "backing-change-postgres-replication-protected-source-undo"

type storedPostgresReplicationProtectedSourceUndo struct {
	Binding             postgresReplicationProtectedSourceRecoveryBinding `json:"binding"`
	ExecutorRevision    int64                                             `json:"executor_revision"`
	ObservationRevision int64                                             `json:"observation_revision"`
	ObservationEvidence workexecution.Input                               `json:"observation_evidence"`
	AdmittedAt          time.Time                                         `json:"admitted_at"`
	ExpiresAt           time.Time                                         `json:"expires_at"`
}

type InterruptedPostgresReplicationProtectedSourceUndo struct {
	InterruptedPostgresReplicationProtectedSource
	Undo                             change.PostgresReplicationProtectedSourceFileUndoGrant
	UndoEvidence                     workexecution.Input
	UndoObservationEvidence          workexecution.Input
	Continuation                     change.PostgresReplicationProtectedSourceContinueUndoGrant
	ContinuationEvidence             workexecution.Input
	ContinuationObservationEvidence  workexecution.Input
	PreviousContinuation             change.PostgresReplicationProtectedSourceContinueUndoGrant
	PreviousContinuationEvidence     workexecution.Input
	UndoPartialObservation           change.PostgresReplicationProtectedSourceFileUndoObservation
	UndoPartialObservationRevision   int64
	UndoPartialObservationEvidence   workexecution.Input
	undoPartialObservationRecordedAt time.Time
	FilesRestored                    change.PostgresReplicationProtectedSourceFilesRestored
	FilesRestoredRevision            int64
	FilesRestoredEvidence            workexecution.Input
	FilesRestoredRecordedAt          time.Time
}

type PreparedInterruptedPostgresReplicationProtectedSourceUndo struct {
	Change         workqueue.Change
	Grant          change.PostgresReplicationProtectedSourceFileUndoGrant
	Evidence       workexecution.Input
	ReplayRevision int64
}

func postgresReplicationProtectedSourceUndoKey(workID string) string {
	return StateKey(workID) + "/postgres-replication-protected-source-undo"
}

// ReadInterruptedPostgresReplicationProtectedSourceUndo selects the recorded
// file custody and any authorized restoration. An existing grant permits
// readback only, including after another replacement Agent takes over.
func (repository *Repository) ReadInterruptedPostgresReplicationProtectedSourceUndo(
	ctx context.Context, ref AttemptRef, revision int64, actor workexecution.Identity, at time.Time,
) (InterruptedPostgresReplicationProtectedSourceUndo, error) {
	var zero InterruptedPostgresReplicationProtectedSourceUndo
	source, err := repository.ReadInterruptedPostgresReplicationProtectedSource(ctx, ref, revision, actor, at)
	if err != nil {
		return zero, err
	}
	return repository.readProtectedSourceUndoFromSource(ctx, ref, revision, source, at)
}

func (repository *Repository) readProtectedSourceUndoFromSource(ctx context.Context, ref AttemptRef, revision int64,
	source InterruptedPostgresReplicationProtectedSource, at time.Time,
) (InterruptedPostgresReplicationProtectedSourceUndo, error) {
	var zero InterruptedPostgresReplicationProtectedSourceUndo
	key, restoredKey := postgresReplicationProtectedSourceUndoKey(
		ref.WorkID,
	), postgresReplicationProtectedSourceFilesRestoredKey(
		ref.WorkID,
	)
	rows, err := repository.readExact(ctx, revision, key, restoredKey)
	if err != nil {
		return zero, err
	}
	defer keyvalue.ClearValues(rows)
	result := InterruptedPostgresReplicationProtectedSourceUndo{InterruptedPostgresReplicationProtectedSource: source}
	if rows[0] == nil {
		if source.ObservationRevision == 0 || rows[1] != nil {
			return zero, invalidPostgresReplicationProtectedSourceUndo()
		}
		result.UndoObservationEvidence = source.ObservationEvidence
	} else {
		if err := repository.openInterruptedPostgresReplicationProtectedSourceUndo(ctx, ref, revision, &result, rows[0], at); err != nil {
			return zero, err
		}
		if err := repository.readProtectedSourceContinuation(ctx, ref, revision, &result, at); err != nil {
			return zero, err
		}
		if rows[1] != nil {
			if err := result.openProtectedSourceFilesRestored(ref, revision, rows[1], at); err != nil {
				return zero, err
			}
		}
	}
	result.Conditions, err = result.joinReplicationCleanupConditions(result.Conditions, []keyvalue.Condition{
		{Key: key, ModRevision: result.Undo.Revision}, {Key: restoredKey, ModRevision: result.FilesRestoredRevision},
	})
	return result, err
}

func (repository *Repository) openInterruptedPostgresReplicationProtectedSourceUndo(
	ctx context.Context, ref AttemptRef, revision int64, scope *InterruptedPostgresReplicationProtectedSourceUndo,
	row *keyvalue.KeyValue, at time.Time,
) error {
	key := postgresReplicationProtectedSourceUndoKey(ref.WorkID)
	saved, err := decode[storedPostgresReplicationProtectedSourceUndo](
		postgresReplicationProtectedSourceUndoKind,
		row,
		key,
		revision,
	)
	actor := saved.Binding.Actor
	originalObservation := scope.InterruptedPostgresReplicationProtectedSource
	originalObservation.Replacement = actor
	if err != nil || row.Version != 1 || saved.Binding != originalObservation.protectedSourceRecoveryBinding(ref) ||
		!validBridgeRetirementActor(ref.Executor, scope.Replacement, actor) ||
		saved.ExecutorRevision <= max(scope.Install.Revision, scope.SourceReceiptRevision) ||
		saved.ExecutorRevision >= row.ModRevision || saved.ExecutorRevision > scope.executorRevision ||
		saved.ObservationRevision >= row.ModRevision || saved.AdmittedAt.After(at) ||
		actor != scope.Replacement && at.Before(saved.ExpiresAt) ||
		!saved.ExpiresAt.Equal(saved.AdmittedAt.Add(change.PostgresReplicationProtectedSourceFileUndoWindow)) {
		return invalidPostgresReplicationProtectedSourceUndo()
	}
	originalObservation.ObservationRevision = 0
	if err := repository.readInterruptedPostgresReplicationProtectedSourceObservation(ctx, ref, revision, &originalObservation, at); err != nil {
		return err
	}
	if originalObservation.ObservationRevision != saved.ObservationRevision ||
		originalObservation.ObservationEvidence != saved.ObservationEvidence ||
		originalObservation.ObservationRecordedAt.After(saved.AdmittedAt) {
		return invalidPostgresReplicationProtectedSourceUndo()
	}
	scope.Undo = change.PostgresReplicationProtectedSourceFileUndoGrant{
		Observation: originalObservation.Observation, ObservationRevision: saved.ObservationRevision,
		Actor: actor, Revision: row.ModRevision, AdmittedAt: saved.AdmittedAt, ExpiresAt: saved.ExpiresAt, Replay: true,
	}
	if scope.Undo.Validate(scope.Forward, scope.Install, scope.Replacement) != nil {
		return invalidPostgresReplicationProtectedSourceUndo()
	}
	scope.Conditions = originalObservation.Conditions
	scope.UndoEvidence = evidence(row.Value, scope.Cutover.Plan)
	scope.UndoObservationEvidence = originalObservation.ObservationEvidence
	return nil
}

// PrepareInterruptedPostgresReplicationProtectedSourceUndo grants a single file
// restoration against the authenticated replacement Agent's observation.
func (repository *Repository) PrepareInterruptedPostgresReplicationProtectedSourceUndo(
	ctx context.Context,
	ref AttemptRef,
	revision int64,
	actor workexecution.Identity,
	observationRevision int64,
	at time.Time,
) (PreparedInterruptedPostgresReplicationProtectedSourceUndo, error) {
	var zero PreparedInterruptedPostgresReplicationProtectedSourceUndo
	scope, err := repository.ReadInterruptedPostgresReplicationProtectedSourceUndo(ctx, ref, revision, actor, at)
	if err != nil {
		return zero, err
	}
	result := PreparedInterruptedPostgresReplicationProtectedSourceUndo{
		Change: workqueue.Change{Conditions: scope.Conditions},
	}
	if scope.Undo.Revision != 0 {
		if observationRevision != scope.Undo.ObservationRevision {
			return zero, invalidPostgresReplicationProtectedSourceUndo()
		}
		result.Grant, result.Evidence, result.ReplayRevision = scope.Undo, scope.UndoEvidence, scope.Undo.Revision
		return result, nil
	}
	if observationRevision != scope.ObservationRevision || at.Before(scope.ObservationRecordedAt) ||
		len(scope.Conditions)+1 > scope.replicationCleanupGuardLimit() {
		return zero, invalidPostgresReplicationProtectedSourceUndo()
	}
	grant := change.PostgresReplicationProtectedSourceFileUndoGrant{
		Observation:         scope.Observation,
		ObservationRevision: observationRevision,
		Actor:               actor,
		AdmittedAt:          at,
		ExpiresAt:           at.Add(change.PostgresReplicationProtectedSourceFileUndoWindow),
	}
	prospective := grant
	prospective.Revision = revision + 1
	if prospective.Validate(scope.Forward, scope.Install, actor) != nil {
		return zero, invalidPostgresReplicationProtectedSourceUndo()
	}
	raw, err := encode(postgresReplicationProtectedSourceUndoKind, storedPostgresReplicationProtectedSourceUndo{
		Binding: scope.protectedSourceRecoveryBinding(
			ref,
		), ExecutorRevision: scope.executorRevision, ObservationRevision: observationRevision,
		ObservationEvidence: scope.ObservationEvidence, AdmittedAt: at, ExpiresAt: grant.ExpiresAt,
	})
	if err != nil {
		return zero, err
	}
	result.Grant, result.Evidence = grant, evidence(raw, scope.Cutover.Plan)
	result.Change.Mutations = []keyvalue.Mutation{{
		Type: keyvalue.MutationPut, Key: postgresReplicationProtectedSourceUndoKey(ref.WorkID), Value: raw,
	}}
	return result, nil
}

func invalidPostgresReplicationProtectedSourceUndo() error {
	return conflict(
		"PostgreSQL protected source restoration requires its exact interrupted install, recorded file custody and one-use undo grant",
	)
}
