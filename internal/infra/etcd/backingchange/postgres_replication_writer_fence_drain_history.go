package backingchange

import (
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
)

func (scope *InterruptedPostgresReplicationWriterFence) openInterruptedPostgresReplicationWriterDrain(
	ref AttemptRef, loaded snapshot, isolation PreparedPostgresReplicationWriterFenceObservation,
	grantRow, receiptRow *keyvalue.KeyValue, at time.Time,
) error {
	if grantRow == nil && receiptRow == nil {
		return nil
	}
	intent := change.PostgresReplicationWriterDrainIntent{Fence: isolation.Observation.Intent,
		IsolationRevision: isolation.ReplayRevision, IsolationEvidence: isolation.Evidence}
	if intent.Validate(isolation.Observation) != nil {
		return invalidInterruptedPostgresReplicationWriterFence()
	}
	revision := loaded.view.Work.ReadRevision
	earliest, grantRevision := isolation.RecordedAt, int64(0)
	if grantRow != nil {
		grant, err := openPostgresReplicationWriterDrain(ref, revision, grantRow,
			postgresReplicationWriterDrainScope{loaded: loaded, fence: isolation, intent: intent}, at)
		if err != nil || at.Before(grant.ExpiresAt) {
			return invalidInterruptedPostgresReplicationWriterFence()
		}
		earliest, grantRevision, scope.DrainGrant = grant.AdmittedAt, grant.Revision, &grant
		scope.DrainGrantEvidence = evidence(grantRow.Value, scope.Cutover.Plan)
	}
	if receiptRow == nil {
		return nil
	}
	saved, err := decode[storedPostgresReplicationWriterDrainObservation](
		postgresReplicationWriterDrainObservationKind,
		receiptRow,
		postgresReplicationWriterDrainObservationKey(ref.WorkID),
		revision,
	)
	deadline := minPostgresReplicationBridgeDeadline(scope.Forward.Deadline, loaded.view.Work.Task.Task.Deadline)
	if err != nil || saved.Attempt != ref || saved.RecordedAt.After(at) || !saved.RecordedAt.Before(deadline) {
		return invalidInterruptedPostgresReplicationWriterFence()
	}
	proof, err := validatePostgresReplicationWriterDrainObservation(
		saved.Observation,
		intent,
		grantRevision,
		earliest,
		saved.RecordedAt,
	)
	if err != nil {
		return err
	}
	scope.Drain, scope.DrainRevision, scope.DrainEvidence, scope.DrainRecordedAt =
		saved.Observation, receiptRow.ModRevision, proof, saved.RecordedAt
	return nil
}
