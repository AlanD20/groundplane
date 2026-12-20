package backingchange

import (
	"context"
	"strconv"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/postgres16protocol"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

const postgresReplicationProtectedSourceSQLObservationKind = "backing-change-postgres-replication-protected-source-sql-observation"

type InterruptedPostgresReplicationProtectedSourceSQL struct {
	InterruptedPostgresReplicationProtectedSourceUndo
	SQLObservation           change.PostgresReplicationSourceSQLRecoveryObservation
	SQLObservationRevision   int64
	SQLObservationEvidence   workexecution.Input
	SQLObservationRecordedAt time.Time
}

type PreparedInterruptedPostgresReplicationProtectedSourceSQLObservation struct {
	Change         workqueue.Change
	Observation    change.PostgresReplicationSourceSQLRecoveryObservation
	Evidence       workexecution.Input
	ReplayRevision int64
}

type storedPostgresReplicationProtectedSourceSQLObservation struct {
	Binding               postgresReplicationProtectedSourceRecoveryBinding      `json:"binding"`
	ExecutorRevision      int64                                                  `json:"executor_revision"`
	FilesRestoredRevision int64                                                  `json:"files_restored_revision"`
	FilesRestoredEvidence workexecution.Input                                    `json:"files_restored_evidence"`
	Observation           change.PostgresReplicationSourceSQLRecoveryObservation `json:"observation"`
	RecordedAt            time.Time                                              `json:"recorded_at"`
}

func postgresReplicationProtectedSourceSQLObservationKey(workID string, actor workexecution.Identity) string {
	return StateKey(
		workID,
	) + "/postgres-replication-protected-source-sql-observation/" + actor.AgentID + "/" + strconv.FormatUint(
		actor.Generation,
		10,
	)
}

// ReadInterruptedPostgresReplicationProtectedSourceSQL requires the original
// file restoration receipt before the replacement can report loaded state.
func (repository *Repository) ReadInterruptedPostgresReplicationProtectedSourceSQL(ctx context.Context,
	ref AttemptRef, revision int64, actor workexecution.Identity, at time.Time,
) (InterruptedPostgresReplicationProtectedSourceSQL, error) {
	var zero InterruptedPostgresReplicationProtectedSourceSQL
	undo, err := repository.ReadInterruptedPostgresReplicationProtectedSourceUndo(ctx, ref, revision, actor, at)
	if err != nil {
		return zero, err
	}
	return repository.readProtectedSourceSQLFromUndo(ctx, ref, revision, undo, at)
}

func (repository *Repository) readProtectedSourceSQLFromUndo(ctx context.Context, ref AttemptRef, revision int64,
	undo InterruptedPostgresReplicationProtectedSourceUndo, at time.Time,
) (InterruptedPostgresReplicationProtectedSourceSQL, error) {
	var zero InterruptedPostgresReplicationProtectedSourceSQL
	if undo.FilesRestoredRevision <= undo.Undo.Revision || undo.Undo.Revision <= undo.Install.Revision ||
		undo.FilesRestoredEvidence.Validate() != nil || undo.FilesRestoredEvidence.ID != undo.Cutover.Plan.ID {
		return zero, invalidPostgresReplicationProtectedSourceSQL()
	}
	scope := InterruptedPostgresReplicationProtectedSourceSQL{InterruptedPostgresReplicationProtectedSourceUndo: undo}
	if err := repository.readInterruptedPostgresReplicationProtectedSourceSQLObservation(ctx, ref, revision, &scope, at); err != nil {
		return zero, err
	}
	return scope, nil
}

// PrepareInterruptedPostgresReplicationProtectedSourceSQLObservation records
// verified SQL state only. It never grants reload, role or file effects, or
// releases claims for any earlier preparation step.
func (repository *Repository) PrepareInterruptedPostgresReplicationProtectedSourceSQLObservation(ctx context.Context,
	ref AttemptRef, revision int64, actor workexecution.Identity,
	observed change.PostgresReplicationSourceSQLRecoveryObservation, at time.Time,
) (PreparedInterruptedPostgresReplicationProtectedSourceSQLObservation, error) {
	var zero PreparedInterruptedPostgresReplicationProtectedSourceSQLObservation
	scope, err := repository.ReadInterruptedPostgresReplicationProtectedSourceSQL(ctx, ref, revision, actor, at)
	if err != nil {
		return zero, err
	}
	result := PreparedInterruptedPostgresReplicationProtectedSourceSQLObservation{
		Change: workqueue.Change{Conditions: scope.Conditions}, Observation: observed,
	}
	if scope.SQLObservationRevision > 0 {
		if scope.SQLObservation != observed {
			return zero, invalidPostgresReplicationProtectedSourceSQL()
		}
		result.Evidence, result.ReplayRevision = scope.SQLObservationEvidence, scope.SQLObservationRevision
		return result, nil
	}
	if !scope.validProtectedSourceSQLObservation(observed, at) {
		return zero, invalidPostgresReplicationProtectedSourceSQL()
	}
	guards, err := repository.requirePostgresReplicationProtectedSetupAbsenceWithin(
		ctx,
		revision,
		scope.replicationCleanupGuardLimit(),
		scope.Conditions,
		postgresReplicationProtectedSourceReloadKey(
			ref.WorkID,
		),
		postgresReplicationProtectedSourceReloadedKey(ref.WorkID),
	)
	if err != nil {
		return zero, err
	}
	result.Change.Conditions = guards
	raw, err := encode(
		postgresReplicationProtectedSourceSQLObservationKind,
		storedPostgresReplicationProtectedSourceSQLObservation{
			Binding: scope.protectedSourceRecoveryBinding(ref), ExecutorRevision: scope.executorRevision,
			FilesRestoredRevision: scope.FilesRestoredRevision, FilesRestoredEvidence: scope.FilesRestoredEvidence,
			Observation: observed, RecordedAt: at,
		},
	)
	if err != nil {
		return zero, err
	}
	result.Change.Mutations = []keyvalue.Mutation{{Type: keyvalue.MutationPut,
		Key: postgresReplicationProtectedSourceSQLObservationKey(ref.WorkID, actor), Value: raw}}
	result.Evidence = evidence(raw, scope.Cutover.Plan)
	return result, nil
}

func (repository *Repository) readInterruptedPostgresReplicationProtectedSourceSQLObservation(ctx context.Context,
	ref AttemptRef, revision int64, scope *InterruptedPostgresReplicationProtectedSourceSQL, at time.Time,
) error {
	key := postgresReplicationProtectedSourceSQLObservationKey(ref.WorkID, scope.Replacement)
	rows, err := repository.readExact(ctx, revision, key)
	if err != nil {
		return err
	}
	defer keyvalue.ClearValues(rows)
	if row := rows[0]; row != nil {
		saved, err := decode[storedPostgresReplicationProtectedSourceSQLObservation](
			postgresReplicationProtectedSourceSQLObservationKind,
			row,
			key,
			revision,
		)
		if err != nil || row.Version != 1 || saved.Binding != scope.protectedSourceRecoveryBinding(ref) ||
			saved.FilesRestoredRevision != scope.FilesRestoredRevision || saved.FilesRestoredEvidence != scope.FilesRestoredEvidence ||
			row.ModRevision <= scope.FilesRestoredRevision || saved.ExecutorRevision <= max(scope.Install.Revision, scope.SourceReceiptRevision) ||
			saved.ExecutorRevision >= row.ModRevision || saved.ExecutorRevision > scope.executorRevision ||
			saved.RecordedAt.After(
				at,
			) || !scope.validProtectedSourceSQLObservation(saved.Observation, saved.RecordedAt) {
			return invalidPostgresReplicationProtectedSourceSQL()
		}
		scope.SQLObservation, scope.SQLObservationRevision, scope.SQLObservationRecordedAt = saved.Observation, row.ModRevision, saved.RecordedAt
		scope.SQLObservationEvidence = evidence(row.Value, scope.Cutover.Plan)
	}
	scope.Conditions, err = scope.replicationCleanupRecordGuard(scope.Conditions, key, rows[0])
	return err
}

func (scope InterruptedPostgresReplicationProtectedSourceSQL) validProtectedSourceSQLObservation(
	observed change.PostgresReplicationSourceSQLRecoveryObservation, at time.Time,
) bool {
	if observed.Validate(scope.Forward, scope.Receipt, scope.Install, scope.FilesRestored) != nil ||
		!freshPostgresReplicationStandbyObservation(observed.ObservedAt, scope.FilesRestoredRecordedAt, at) {
		return false
	}
	if scope.SourceReceiptRevision == 0 {
		return true
	}
	prior, _ := postgres16protocol.ParseWALLSN(scope.SourceReceipt.Source.FlushLSN)
	current, _ := postgres16protocol.ParseWALLSN(observed.Source.FlushLSN)
	return observed.Role == scope.SourceReceipt.Role &&
		observed.Source.SystemID == scope.SourceReceipt.Source.SystemID &&
		observed.Source.Timeline == scope.SourceReceipt.Source.Timeline &&
		current >= prior &&
		!observed.ConfigLoadedAt.Before(scope.SourceReceipt.ConfigLoadedAt)
}

func invalidPostgresReplicationProtectedSourceSQL() error {
	return conflict("PostgreSQL source SQL recovery requires verified original files and exact replacement evidence")
}
