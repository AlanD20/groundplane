package backingchange

import (
	"context"
	"strconv"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

const postgresReplicationProtectedSourceUndoPartialObservationKind = "backing-change-postgres-replication-protected-source-undo-partial-observation"

type storedPostgresReplicationProtectedSourceUndoPartialObservation struct {
	Binding          postgresReplicationProtectedSourceRecoveryBinding            `json:"binding"`
	UndoEvidence     workexecution.Input                                          `json:"undo_evidence"`
	ExecutorRevision int64                                                        `json:"executor_revision"`
	Observation      change.PostgresReplicationProtectedSourceFileUndoObservation `json:"observation"`
	RecordedAt       time.Time                                                    `json:"recorded_at"`
}

type protectedSourceUndoPartialObservation struct {
	Observation change.PostgresReplicationProtectedSourceFileUndoObservation
	Evidence    workexecution.Input
	RecordedAt  time.Time
	Revision    int64
	Condition   keyvalue.Condition
}

type PreparedInterruptedPostgresReplicationProtectedSourceUndoObservation struct {
	Change         workqueue.Change
	Observation    change.PostgresReplicationProtectedSourceFileUndoObservation
	Evidence       workexecution.Input
	ReplayRevision int64
}

func postgresReplicationProtectedSourceUndoPartialObservationKey(
	workID string,
	predecessor int64,
	actor workexecution.Identity,
) string {
	return StateKey(workID) + "/postgres-replication-protected-source-undo-partial-observation/" +
		strconv.FormatInt(predecessor, 10) + "/" + actor.AgentID + "/" + strconv.FormatUint(actor.Generation, 10)
}

func (repository *Repository) PrepareInterruptedPostgresReplicationProtectedSourceUndoObservation(
	ctx context.Context, ref AttemptRef, revision int64, actor workexecution.Identity,
	observed change.PostgresReplicationProtectedSourceFileUndoObservation, at time.Time,
) (PreparedInterruptedPostgresReplicationProtectedSourceUndoObservation, error) {
	var zero PreparedInterruptedPostgresReplicationProtectedSourceUndoObservation
	scope, err := repository.ReadInterruptedPostgresReplicationProtectedSourceUndoContinuation(
		ctx,
		ref,
		revision,
		actor,
		at,
	)
	if err != nil {
		return zero, err
	}
	if observed.Actor != actor {
		return zero, invalidPostgresReplicationProtectedSourceUndo()
	}
	result := PreparedInterruptedPostgresReplicationProtectedSourceUndoObservation{
		Change: workqueue.Change{Conditions: scope.Conditions}, Observation: observed,
	}
	if scope.UndoPartialObservationRevision != 0 && scope.UndoPartialObservation == observed {
		result.Evidence, result.ReplayRevision = scope.UndoPartialObservationEvidence, scope.UndoPartialObservationRevision
		return result, nil
	}
	if scope.Continuation.Revision != 0 && scope.Continuation.Observation == observed {
		result.Evidence, result.ReplayRevision = scope.ContinuationObservationEvidence, scope.Continuation.ObservationRevision
		return result, nil
	}
	if scope.UndoPartialObservationRevision != 0 || scope.FilesRestoredRevision != 0 ||
		!scope.validProtectedSourceUndoPartialObservation(
			observed,
			actor,
			at,
		) || len(scope.Conditions)+1 > scope.replicationCleanupGuardLimit() {
		return zero, invalidPostgresReplicationProtectedSourceUndo()
	}
	raw, err := encode(
		postgresReplicationProtectedSourceUndoPartialObservationKind,
		storedPostgresReplicationProtectedSourceUndoPartialObservation{
			Binding:          scope.protectedSourceRecoveryBinding(ref),
			UndoEvidence:     scope.UndoEvidence,
			ExecutorRevision: scope.executorRevision,
			Observation:      observed,
			RecordedAt:       at,
		},
	)
	if err != nil {
		return zero, err
	}
	result.Change.Mutations = []keyvalue.Mutation{{
		Type: keyvalue.MutationPut, Key: postgresReplicationProtectedSourceUndoPartialObservationKey(ref.WorkID, observed.PreviousRevision, actor),
		Value: raw,
	}}
	result.Evidence = evidence(raw, scope.Cutover.Plan)
	return result, nil
}

func (repository *Repository) readProtectedSourceUndoPartialObservation(
	ctx context.Context,
	ref AttemptRef,
	revision int64,
	scope InterruptedPostgresReplicationProtectedSourceUndo,
	predecessor int64,
	actor workexecution.Identity,
	at time.Time,
) (protectedSourceUndoPartialObservation, error) {
	var zero protectedSourceUndoPartialObservation
	key := postgresReplicationProtectedSourceUndoPartialObservationKey(ref.WorkID, predecessor, actor)
	rows, err := repository.readExact(ctx, revision, key)
	if err != nil {
		return zero, err
	}
	defer keyvalue.ClearValues(rows)
	row := rows[0]
	if row == nil {
		return protectedSourceUndoPartialObservation{Condition: keyvalue.Condition{Key: key}}, nil
	}
	saved, err := decode[storedPostgresReplicationProtectedSourceUndoPartialObservation](
		postgresReplicationProtectedSourceUndoPartialObservationKind, row, key, revision)
	expected := scope.protectedSourceRecoveryBinding(ref)
	expected.Actor = actor
	if err != nil || row.Version != 1 || row.ModRevision <= max(predecessor, scope.Undo.Revision) ||
		saved.Binding != expected || saved.UndoEvidence != scope.UndoEvidence ||
		saved.ExecutorRevision <= max(scope.Install.Revision, scope.SourceReceiptRevision) ||
		saved.ExecutorRevision >= row.ModRevision || saved.ExecutorRevision > scope.executorRevision ||
		saved.Observation.UndoRevision != scope.Undo.Revision || saved.Observation.PreviousRevision != predecessor ||
		saved.Observation.Actor != actor || saved.RecordedAt.After(at) ||
		!freshPostgresReplicationStandbyObservation(
			saved.Observation.ObservedAt,
			scope.Undo.ExpiresAt,
			saved.RecordedAt,
		) {
		return zero, invalidPostgresReplicationProtectedSourceUndo()
	}
	return protectedSourceUndoPartialObservation{
		Observation: saved.Observation,
		Evidence:    evidence(row.Value, scope.Cutover.Plan),
		RecordedAt:  saved.RecordedAt,
		Revision:    row.ModRevision,
		Condition:   keyvalue.Condition{Key: key, ModRevision: row.ModRevision},
	}, nil
}

func (scope InterruptedPostgresReplicationProtectedSourceUndo) validProtectedSourceUndoPartialObservation(
	observed change.PostgresReplicationProtectedSourceFileUndoObservation, actor workexecution.Identity, at time.Time,
) bool {
	if observed.PreviousRevision != scope.Continuation.Revision ||
		!freshPostgresReplicationStandbyObservation(observed.ObservedAt, scope.Undo.ExpiresAt, at) {
		return false
	}
	if scope.Continuation.Revision == 0 {
		return observed.Validate(scope.Undo, actor) == nil
	}
	return observed.ValidateAfterContinuation(scope.Undo, scope.Continuation, actor) == nil
}
