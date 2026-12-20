package backingchange

import (
	"context"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

const postgresReplicationProtectedSourceFilesRestoredKind = "backing-change-postgres-replication-protected-source-files-restored"

type storedPostgresReplicationProtectedSourceFilesRestored struct {
	Binding              postgresReplicationProtectedSourceRecoveryBinding      `json:"binding"`
	UndoEvidence         workexecution.Input                                    `json:"undo_evidence"`
	ContinuationEvidence workexecution.Input                                    `json:"continuation_evidence,omitzero"`
	ExecutorRevision     int64                                                  `json:"executor_revision"`
	Restored             change.PostgresReplicationProtectedSourceFilesRestored `json:"restored"`
	RecordedAt           time.Time                                              `json:"recorded_at"`
}

type PreparedInterruptedPostgresReplicationProtectedSourceFilesRestored struct {
	Change         workqueue.Change
	Restored       change.PostgresReplicationProtectedSourceFilesRestored
	Evidence       workexecution.Input
	ReplayRevision int64
}

func postgresReplicationProtectedSourceFilesRestoredKey(workID string) string {
	return StateKey(workID) + "/postgres-replication-protected-source-files-restored"
}

// PrepareInterruptedPostgresReplicationProtectedSourceFilesRestored records
// the restored file inodes with retained journal and TLS custody. This receipt
// leaves Work running and authorizes no later cleanup or SQL operations.
func (repository *Repository) PrepareInterruptedPostgresReplicationProtectedSourceFilesRestored(
	ctx context.Context, ref AttemptRef, revision int64, actor workexecution.Identity,
	restored change.PostgresReplicationProtectedSourceFilesRestored, at time.Time,
) (PreparedInterruptedPostgresReplicationProtectedSourceFilesRestored, error) {
	var zero PreparedInterruptedPostgresReplicationProtectedSourceFilesRestored
	scope, err := repository.ReadInterruptedPostgresReplicationProtectedSourceUndo(ctx, ref, revision, actor, at)
	if err != nil {
		return zero, err
	}
	if restored.Actor != actor {
		return zero, invalidPostgresReplicationProtectedSourceUndo()
	}
	result := PreparedInterruptedPostgresReplicationProtectedSourceFilesRestored{
		Change: workqueue.Change{Conditions: scope.Conditions}, Restored: restored,
	}
	if scope.FilesRestoredRevision > 0 {
		if scope.FilesRestored != restored {
			return zero, invalidPostgresReplicationProtectedSourceUndo()
		}
		result.Evidence, result.ReplayRevision = scope.FilesRestoredEvidence, scope.FilesRestoredRevision
		return result, nil
	}
	if scope.Undo.Revision == 0 || !scope.validProtectedSourceFilesRestored(actor, restored, at) ||
		len(scope.Conditions)+1 > scope.replicationCleanupGuardLimit() {
		return zero, invalidPostgresReplicationProtectedSourceUndo()
	}
	raw, err := encode(
		postgresReplicationProtectedSourceFilesRestoredKind,
		storedPostgresReplicationProtectedSourceFilesRestored{
			Binding: scope.protectedSourceRecoveryBinding(
				ref,
			), UndoEvidence: scope.UndoEvidence, ContinuationEvidence: scope.ContinuationEvidence, ExecutorRevision: scope.executorRevision,
			Restored: restored, RecordedAt: at,
		},
	)
	if err != nil {
		return zero, err
	}
	result.Change.Mutations = []keyvalue.Mutation{{
		Type: keyvalue.MutationPut, Key: postgresReplicationProtectedSourceFilesRestoredKey(ref.WorkID), Value: raw,
	}}
	result.Evidence = evidence(raw, scope.Cutover.Plan)
	return result, nil
}

func (scope *InterruptedPostgresReplicationProtectedSourceUndo) openProtectedSourceFilesRestored(
	ref AttemptRef, revision int64, row *keyvalue.KeyValue, at time.Time,
) error {
	key := postgresReplicationProtectedSourceFilesRestoredKey(ref.WorkID)
	saved, err := decode[storedPostgresReplicationProtectedSourceFilesRestored](
		postgresReplicationProtectedSourceFilesRestoredKind, row, key, revision)
	expected := scope.protectedSourceRecoveryBinding(ref)
	expected.Actor = saved.Restored.Actor
	grantRevision, grantActor := scope.Undo.Revision, scope.Undo.Actor
	if scope.Continuation.Revision > 0 {
		grantRevision, grantActor = scope.Continuation.Revision, scope.Continuation.Actor
	}
	if err != nil || row.Version != 1 || row.ModRevision <= grantRevision || saved.Binding != expected ||
		saved.UndoEvidence != scope.UndoEvidence || saved.ContinuationEvidence != scope.ContinuationEvidence ||
		!validBridgeRetirementActor(ref.Executor, scope.Replacement, saved.Restored.Actor) ||
		saved.ExecutorRevision <= max(scope.Install.Revision, scope.SourceReceiptRevision) ||
		saved.ExecutorRevision >= row.ModRevision || saved.ExecutorRevision > scope.executorRevision ||
		saved.Restored.Actor != grantActor && saved.ExecutorRevision <= grantRevision ||
		saved.RecordedAt.After(
			at,
		) || !scope.validProtectedSourceFilesRestored(saved.Restored.Actor, saved.Restored, saved.RecordedAt) {
		return invalidPostgresReplicationProtectedSourceUndo()
	}
	scope.FilesRestored, scope.FilesRestoredRevision, scope.FilesRestoredRecordedAt = saved.Restored, row.ModRevision, saved.RecordedAt
	scope.FilesRestoredEvidence = evidence(row.Value, scope.Cutover.Plan)
	return nil
}

func (scope InterruptedPostgresReplicationProtectedSourceUndo) validProtectedSourceFilesRestored(
	actor workexecution.Identity, restored change.PostgresReplicationProtectedSourceFilesRestored, at time.Time,
) bool {
	if scope.Continuation.Revision > 0 {
		return scope.Continuation.Validate(scope.Forward, scope.Install, scope.Undo, actor) == nil &&
			restored.ValidateContinuation(scope.Undo, scope.Continuation, actor) == nil &&
			freshPostgresReplicationStandbyObservation(restored.ObservedAt, scope.Continuation.AdmittedAt, at)
	}
	return scope.Undo.Validate(scope.Forward, scope.Install, actor) == nil &&
		restored.Validate(scope.Undo, actor) == nil &&
		freshPostgresReplicationStandbyObservation(restored.ObservedAt, scope.Undo.AdmittedAt, at)
}
