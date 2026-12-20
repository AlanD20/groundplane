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

const postgresReplicationProtectedSourceRecoveryObservationKind = "backing-change-postgres-replication-protected-source-recovery-observation"

type postgresReplicationProtectedSourceRecoveryBinding struct {
	Forward                      AttemptRef             `json:"forward"`
	Actor                        workexecution.Identity `json:"actor"`
	VerifyCandidateRevision      int64                  `json:"verify_candidate_revision"`
	InstallRevision              int64                  `json:"install_revision"`
	InstallEvidence              workexecution.Input    `json:"install_evidence"`
	SourceReceiptRevision        int64                  `json:"source_receipt_revision,omitempty"`
	SourceReceiptEvidence        workexecution.Input    `json:"source_receipt_evidence,omitzero"`
	StandbyAccessRetiredRevision int64                  `json:"standby_access_retired_revision,omitempty"`
	StandbyAccessRetiredEvidence workexecution.Input    `json:"standby_access_retired_evidence,omitzero"`
}

type storedPostgresReplicationProtectedSourceRecoveryObservation struct {
	Binding          postgresReplicationProtectedSourceRecoveryBinding            `json:"binding"`
	ExecutorRevision int64                                                        `json:"executor_revision"`
	Observation      change.PostgresReplicationProtectedSourceRecoveryObservation `json:"observation"`
	RecordedAt       time.Time                                                    `json:"recorded_at"`
}

type PreparedInterruptedPostgresReplicationProtectedSourceObservation struct {
	Change         workqueue.Change
	Observation    change.PostgresReplicationProtectedSourceRecoveryObservation
	Evidence       workexecution.Input
	ReplayRevision int64
}

func postgresReplicationProtectedSourceRecoveryObservationKey(workID string, actor workexecution.Identity) string {
	return StateKey(workID) + "/postgres-replication-protected-source-recovery-observation/" +
		actor.AgentID + "/" + strconv.FormatUint(actor.Generation, 10)
}

// PrepareInterruptedPostgresReplicationProtectedSourceObservation records
// the replacement Agent's file custody report. The resulting receipt grants
// neither source configuration changes nor release of claims.
func (repository *Repository) PrepareInterruptedPostgresReplicationProtectedSourceObservation(
	ctx context.Context, ref AttemptRef, revision int64, actor workexecution.Identity,
	observed change.PostgresReplicationProtectedSourceRecoveryObservation, at time.Time,
) (PreparedInterruptedPostgresReplicationProtectedSourceObservation, error) {
	var zero PreparedInterruptedPostgresReplicationProtectedSourceObservation
	scope, err := repository.ReadInterruptedPostgresReplicationProtectedSource(ctx, ref, revision, actor, at)
	if err != nil {
		return zero, err
	}
	result := PreparedInterruptedPostgresReplicationProtectedSourceObservation{
		Change: workqueue.Change{Conditions: scope.Conditions}, Observation: observed,
	}
	if scope.ObservationRevision > 0 {
		if scope.Observation != observed {
			return zero, invalidPostgresReplicationProtectedSetup()
		}
		result.Evidence, result.ReplayRevision = scope.ObservationEvidence, scope.ObservationRevision
		return result, nil
	}
	if !scope.validProtectedSourceObservation(observed, at) {
		return zero, invalidPostgresReplicationProtectedSetup()
	}
	result.Change.Conditions, err = repository.requirePostgresReplicationProtectedSetupAbsenceWithin(
		ctx,
		revision,
		scope.replicationCleanupGuardLimit(),
		scope.Conditions,
		postgresReplicationProtectedSourceUndoKey(
			ref.WorkID,
		),
		postgresReplicationProtectedSourceFilesRestoredKey(ref.WorkID),
	)
	if err != nil {
		return zero, err
	}
	raw, err := encode(
		postgresReplicationProtectedSourceRecoveryObservationKind,
		storedPostgresReplicationProtectedSourceRecoveryObservation{
			Binding: scope.protectedSourceRecoveryBinding(
				ref,
			), ExecutorRevision: scope.executorRevision, Observation: observed, RecordedAt: at,
		},
	)
	if err != nil {
		return zero, err
	}
	result.Change.Mutations = []keyvalue.Mutation{{
		Type: keyvalue.MutationPut, Key: postgresReplicationProtectedSourceRecoveryObservationKey(ref.WorkID, actor), Value: raw,
	}}
	result.Evidence = evidence(raw, scope.Cutover.Plan)
	return result, nil
}

func (repository *Repository) readInterruptedPostgresReplicationProtectedSourceObservation(
	ctx context.Context,
	ref AttemptRef,
	revision int64,
	scope *InterruptedPostgresReplicationProtectedSource,
	at time.Time,
) error {
	key := postgresReplicationProtectedSourceRecoveryObservationKey(ref.WorkID, scope.Replacement)
	rows, err := repository.readExact(ctx, revision, key)
	if err != nil {
		return err
	}
	defer keyvalue.ClearValues(rows)
	if row := rows[0]; row != nil {
		saved, err := decode[storedPostgresReplicationProtectedSourceRecoveryObservation](
			postgresReplicationProtectedSourceRecoveryObservationKind, row, key, revision)
		if err != nil || row.Version != 1 || saved.Binding != scope.protectedSourceRecoveryBinding(ref) ||
			saved.ExecutorRevision <= max(scope.Install.Revision, scope.SourceReceiptRevision) ||
			saved.ExecutorRevision >= row.ModRevision || saved.ExecutorRevision > scope.executorRevision ||
			row.ModRevision <= scope.StandbyAccessRetiredRevision ||
			saved.RecordedAt.After(at) || !scope.validProtectedSourceObservation(saved.Observation, saved.RecordedAt) {
			return invalidPostgresReplicationProtectedSetup()
		}
		scope.Observation, scope.ObservationRevision, scope.ObservationRecordedAt = saved.Observation, row.ModRevision, saved.RecordedAt
		scope.ObservationEvidence = evidence(row.Value, scope.Cutover.Plan)
	}
	scope.Conditions, err = scope.joinReplicationCleanupConditions(scope.Conditions,
		[]keyvalue.Condition{{Key: key, ModRevision: scope.ObservationRevision}})
	return err
}

func (scope InterruptedPostgresReplicationProtectedSource) protectedSourceRecoveryBinding(
	ref AttemptRef,
) postgresReplicationProtectedSourceRecoveryBinding {
	return postgresReplicationProtectedSourceRecoveryBinding{Forward: ref, Actor: scope.Replacement,
		VerifyCandidateRevision: scope.VerifyCandidateRevision, InstallRevision: scope.Install.Revision, InstallEvidence: scope.InstallEvidence,
		SourceReceiptRevision: scope.SourceReceiptRevision, SourceReceiptEvidence: scope.SourceReceiptEvidence,
		StandbyAccessRetiredRevision: scope.StandbyAccessRetiredRevision, StandbyAccessRetiredEvidence: scope.StandbyAccessRetiredEvidence}
}

func (scope InterruptedPostgresReplicationProtectedSource) validProtectedSourceObservation(
	observed change.PostgresReplicationProtectedSourceRecoveryObservation, at time.Time,
) bool {
	if observed.Validate(scope.Forward, scope.Install) != nil ||
		!freshPostgresReplicationStandbyObservation(observed.ObservedAt, scope.Forward.Deadline, at) {
		return false
	}
	if scope.StandbyAccessRetiredRevision > 0 && (at.Before(scope.standbyAccessRetiredRecordedAt) ||
		observed.ObservedAt.Before(scope.standbyAccessRetiredObservedAt) ||
		!validBridgeRetirementActor(scope.Forward.Executor, scope.Replacement, scope.standbyAccessRetiredActor)) {
		return false
	}
	return scope.SourceReceiptRevision == 0 ||
		observed.Files.State == change.PostgresReplicationSourcePublished &&
			observed.Files.InstalledAt.Equal(scope.SourceReceipt.InstalledAt)
}
