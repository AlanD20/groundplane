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

const (
	postgresReplicationProtectedSourceContinuationKind     = "backing-change-postgres-replication-protected-source-undo-continuation"
	postgresReplicationProtectedSourceContinuationHeadKind = "backing-change-postgres-replication-protected-source-undo-continuation-head"
)

type storedPostgresReplicationProtectedSourceContinuationHead struct {
	Predecessor int64 `json:"predecessor"`
}

type storedPostgresReplicationProtectedSourceContinuation struct {
	Binding             postgresReplicationProtectedSourceRecoveryBinding `json:"binding"`
	UndoEvidence        workexecution.Input                               `json:"undo_evidence"`
	ExecutorRevision    int64                                             `json:"executor_revision"`
	PredecessorParent   int64                                             `json:"predecessor_parent"`
	ObservationRevision int64                                             `json:"observation_revision"`
	ObservationEvidence workexecution.Input                               `json:"observation_evidence"`
	AdmittedAt          time.Time                                         `json:"admitted_at"`
	ExpiresAt           time.Time                                         `json:"expires_at"`
}

type PreparedInterruptedPostgresReplicationProtectedSourceUndoContinuation struct {
	Change              workqueue.Change
	Grant               change.PostgresReplicationProtectedSourceContinueUndoGrant
	Evidence            workexecution.Input
	ObservationEvidence workexecution.Input
	ReplayRevision      int64
}

func postgresReplicationProtectedSourceContinuationHeadKey(workID string) string {
	return StateKey(workID) + "/postgres-replication-protected-source-undo-continuation-head"
}

func postgresReplicationProtectedSourceContinuationKey(workID string, predecessor int64) string {
	return StateKey(
		workID,
	) + "/postgres-replication-protected-source-undo-continuation/" + strconv.FormatInt(
		predecessor,
		10,
	)
}

func (repository *Repository) ReadInterruptedPostgresReplicationProtectedSourceUndoContinuation(
	ctx context.Context, ref AttemptRef, revision int64, actor workexecution.Identity, at time.Time,
) (InterruptedPostgresReplicationProtectedSourceUndo, error) {
	scope, err := repository.ReadInterruptedPostgresReplicationProtectedSourceUndo(ctx, ref, revision, actor, at)
	if err != nil {
		return scope, err
	}
	if scope.Undo.Revision == 0 {
		return InterruptedPostgresReplicationProtectedSourceUndo{}, invalidPostgresReplicationProtectedSourceUndo()
	}
	return scope, nil
}

// PrepareInterruptedPostgresReplicationProtectedSourceUndoContinuation grants
// one bounded continuation after exact file custody has been observed. The
// immutable grant and the active round pointer advance together.
func (repository *Repository) PrepareInterruptedPostgresReplicationProtectedSourceUndoContinuation(
	ctx context.Context,
	ref AttemptRef,
	revision int64,
	actor workexecution.Identity,
	observationRevision int64,
	at time.Time,
) (PreparedInterruptedPostgresReplicationProtectedSourceUndoContinuation, error) {
	var zero PreparedInterruptedPostgresReplicationProtectedSourceUndoContinuation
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
	result := PreparedInterruptedPostgresReplicationProtectedSourceUndoContinuation{
		Change: workqueue.Change{Conditions: scope.Conditions},
	}
	if scope.Continuation.Revision != 0 && observationRevision == scope.Continuation.ObservationRevision {
		if scope.Continuation.Actor != actor && at.Before(scope.Continuation.ExpiresAt) {
			return zero, invalidPostgresReplicationProtectedSourceUndo()
		}
		result.Grant, result.Evidence = scope.Continuation, scope.ContinuationEvidence
		result.ObservationEvidence, result.ReplayRevision = scope.ContinuationObservationEvidence, scope.Continuation.Revision
		return result, nil
	}
	if scope.FilesRestoredRevision != 0 || observationRevision <= 0 ||
		observationRevision != scope.UndoPartialObservationRevision || at.Before(scope.undoPartialObservationRecordedAt) ||
		len(scope.Conditions)+2 > scope.replicationCleanupGuardLimit() {
		return zero, invalidPostgresReplicationProtectedSourceUndo()
	}
	grant := change.PostgresReplicationProtectedSourceContinueUndoGrant{
		Observation: scope.UndoPartialObservation, ObservationRevision: observationRevision,
		Actor: actor, AdmittedAt: at, ExpiresAt: at.Add(change.PostgresReplicationProtectedSourceFileUndoWindow),
	}
	prospective := grant
	prospective.Revision = revision + 1
	if prospective.Validate(scope.Forward, scope.Install, scope.Undo, actor) != nil {
		return zero, invalidPostgresReplicationProtectedSourceUndo()
	}
	predecessor := scope.Continuation.Revision
	raw, err := encode(
		postgresReplicationProtectedSourceContinuationKind,
		storedPostgresReplicationProtectedSourceContinuation{
			Binding: scope.protectedSourceRecoveryBinding(
				ref,
			), UndoEvidence: scope.UndoEvidence, ExecutorRevision: scope.executorRevision,
			PredecessorParent: scope.Continuation.Observation.PreviousRevision, ObservationRevision: observationRevision,
			ObservationEvidence: scope.UndoPartialObservationEvidence, AdmittedAt: grant.AdmittedAt, ExpiresAt: grant.ExpiresAt,
		},
	)
	if err != nil {
		return zero, err
	}
	head, err := encode(postgresReplicationProtectedSourceContinuationHeadKind,
		storedPostgresReplicationProtectedSourceContinuationHead{Predecessor: predecessor})
	if err != nil {
		return zero, err
	}
	result.Grant, result.Evidence = grant, evidence(raw, scope.Cutover.Plan)
	result.ObservationEvidence = scope.UndoPartialObservationEvidence
	result.Change.Mutations = []keyvalue.Mutation{
		{
			Type:  keyvalue.MutationPut,
			Key:   postgresReplicationProtectedSourceContinuationKey(ref.WorkID, predecessor),
			Value: raw,
		},
		{
			Type:  keyvalue.MutationPut,
			Key:   postgresReplicationProtectedSourceContinuationHeadKey(ref.WorkID),
			Value: head,
		},
	}
	return result, nil
}

func (repository *Repository) readProtectedSourceContinuation(ctx context.Context, ref AttemptRef, revision int64,
	scope *InterruptedPostgresReplicationProtectedSourceUndo, at time.Time,
) error {
	headKey := postgresReplicationProtectedSourceContinuationHeadKey(ref.WorkID)
	rows, err := repository.readExact(ctx, revision, headKey)
	if err != nil {
		return err
	}
	defer keyvalue.ClearValues(rows)
	headRevision := int64(0)
	if row := rows[0]; row != nil {
		head, err := decode[storedPostgresReplicationProtectedSourceContinuationHead](
			postgresReplicationProtectedSourceContinuationHeadKind, row, headKey, revision)
		if err != nil || head.Predecessor < 0 || head.Predecessor >= row.ModRevision {
			return invalidPostgresReplicationProtectedSourceUndo()
		}
		headRevision = row.ModRevision
		if err := repository.openProtectedSourceContinuation(ctx, ref, revision, scope, head.Predecessor, headRevision, at); err != nil {
			return err
		}
	}
	observed, err := repository.readProtectedSourceUndoPartialObservation(
		ctx,
		ref,
		revision,
		*scope,
		headRevision,
		scope.Replacement,
		at,
	)
	if err != nil {
		return err
	}
	if observed.Revision > 0 &&
		!scope.validProtectedSourceUndoPartialObservation(
			observed.Observation,
			scope.Replacement,
			observed.RecordedAt,
		) {
		return invalidPostgresReplicationProtectedSourceUndo()
	}
	scope.UndoPartialObservation, scope.UndoPartialObservationRevision = observed.Observation, observed.Revision
	scope.UndoPartialObservationEvidence, scope.undoPartialObservationRecordedAt = observed.Evidence, observed.RecordedAt
	scope.Conditions, err = scope.joinReplicationCleanupConditions(scope.Conditions, []keyvalue.Condition{
		{Key: headKey, ModRevision: headRevision}, observed.Condition,
		{Key: postgresReplicationProtectedSourceContinuationKey(ref.WorkID, headRevision)},
	})
	return err
}
