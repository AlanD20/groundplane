package backingchange

import (
	"context"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
)

type openedPostgresReplicationProtectedSourceContinuation struct {
	Grant             change.PostgresReplicationProtectedSourceContinueUndoGrant
	Evidence          workexecution.Input
	Observation       protectedSourceUndoPartialObservation
	PredecessorParent int64
	Conditions        []keyvalue.Condition
}

func (repository *Repository) openProtectedSourceContinuation(ctx context.Context, ref AttemptRef, revision int64,
	scope *InterruptedPostgresReplicationProtectedSourceUndo, predecessor, grantRevision int64, at time.Time,
) error {
	current, err := repository.readProtectedSourceContinuationGrant(
		ctx,
		ref,
		revision,
		*scope,
		predecessor,
		grantRevision,
		at,
	)
	if err != nil {
		return err
	}
	scope.Continuation, scope.ContinuationEvidence = current.Grant, current.Evidence
	scope.ContinuationObservationEvidence = current.Observation.Evidence
	if predecessor > 0 {
		previous, err := repository.readProtectedSourceContinuationGrant(
			ctx, ref, revision, *scope, current.PredecessorParent, predecessor, at)
		if err != nil {
			return err
		}
		if current.Observation.Observation.ValidateAfterContinuation(
			scope.Undo,
			previous.Grant,
			current.Grant.Actor,
		) != nil ||
			current.Grant.AdmittedAt.Before(previous.Grant.ExpiresAt) {
			return invalidPostgresReplicationProtectedSourceUndo()
		}
		scope.PreviousContinuation, scope.PreviousContinuationEvidence = previous.Grant, previous.Evidence
		scope.Conditions, err = scope.joinReplicationCleanupConditions(scope.Conditions, previous.Conditions)
		if err != nil {
			return err
		}
	} else if current.Observation.Observation.Validate(scope.Undo, current.Grant.Actor) != nil {
		return invalidPostgresReplicationProtectedSourceUndo()
	}
	scope.Conditions, err = scope.joinReplicationCleanupConditions(scope.Conditions, current.Conditions)
	return err
}

func (repository *Repository) readProtectedSourceContinuationGrant(ctx context.Context, ref AttemptRef, revision int64,
	scope InterruptedPostgresReplicationProtectedSourceUndo, predecessor, grantRevision int64, at time.Time,
) (openedPostgresReplicationProtectedSourceContinuation, error) {
	var zero openedPostgresReplicationProtectedSourceContinuation
	key := postgresReplicationProtectedSourceContinuationKey(ref.WorkID, predecessor)
	rows, err := repository.readExact(ctx, revision, key)
	if err != nil {
		return zero, err
	}
	defer keyvalue.ClearValues(rows)
	row := rows[0]
	saved, err := decode[storedPostgresReplicationProtectedSourceContinuation](
		postgresReplicationProtectedSourceContinuationKind,
		row,
		key,
		revision,
	)
	expected := scope.protectedSourceRecoveryBinding(ref)
	expected.Actor = saved.Binding.Actor
	if err != nil || row.Version != 1 || row.ModRevision != grantRevision || saved.Binding != expected ||
		saved.UndoEvidence != scope.UndoEvidence || !validBridgeRetirementActor(ref.Executor, scope.Replacement, saved.Binding.Actor) ||
		saved.PredecessorParent < 0 || predecessor == 0 && saved.PredecessorParent != 0 ||
		predecessor > 0 && saved.PredecessorParent >= predecessor ||
		saved.ObservationRevision <= max(
			predecessor,
			scope.Undo.Revision,
		) || saved.ObservationRevision >= grantRevision ||
		saved.ExecutorRevision <= max(scope.Install.Revision, scope.SourceReceiptRevision) ||
		saved.ExecutorRevision >= grantRevision || saved.ExecutorRevision > scope.executorRevision ||
		saved.AdmittedAt.After(
			at,
		) || !saved.ExpiresAt.Equal(saved.AdmittedAt.Add(change.PostgresReplicationProtectedSourceFileUndoWindow)) {
		return zero, invalidPostgresReplicationProtectedSourceUndo()
	}
	observation, err := repository.readProtectedSourceUndoPartialObservation(
		ctx,
		ref,
		revision,
		scope,
		predecessor,
		saved.Binding.Actor,
		at,
	)
	if err != nil {
		return zero, err
	}
	if observation.Revision != saved.ObservationRevision || observation.Evidence != saved.ObservationEvidence ||
		observation.RecordedAt.After(saved.AdmittedAt) {
		return zero, invalidPostgresReplicationProtectedSourceUndo()
	}
	grant := change.PostgresReplicationProtectedSourceContinueUndoGrant{
		Observation: observation.Observation, ObservationRevision: observation.Revision, Actor: saved.Binding.Actor,
		Revision: grantRevision, AdmittedAt: saved.AdmittedAt, ExpiresAt: saved.ExpiresAt, Replay: true,
	}
	if grant.Validate(scope.Forward, scope.Install, scope.Undo, scope.Replacement) != nil {
		return zero, invalidPostgresReplicationProtectedSourceUndo()
	}
	return openedPostgresReplicationProtectedSourceContinuation{
		Grant:             grant,
		Evidence:          evidence(row.Value, scope.Cutover.Plan),
		Observation:       observation,
		PredecessorParent: saved.PredecessorParent,
		Conditions: []keyvalue.Condition{
			{Key: key, ModRevision: row.ModRevision}, observation.Condition,
		},
	}, nil
}
