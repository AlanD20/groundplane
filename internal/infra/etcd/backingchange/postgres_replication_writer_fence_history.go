package backingchange

import (
	"context"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
)

func (repository *Repository) readHistoricalPostgresReplicationWriterFenceObservation(
	ctx context.Context,
	ref AttemptRef,
	loaded snapshot,
	fenceRevision int64,
	at time.Time,
) (PreparedPostgresReplicationWriterFenceObservation, error) {
	var zero PreparedPostgresReplicationWriterFenceObservation
	cutover := loaded.state.Cutover
	if loaded.state.Plan.Operation != change.ChangeRuntime || len(cutover.Receipts) < 2 {
		return zero, invalidPostgresReplicationWriterFence()
	}
	fence := cutover.Receipts[1]
	standby, err := repository.readPostgresReplicationVerifiedStandby(ctx, ref, loaded, at)
	if err != nil {
		return zero, err
	}
	workID, revision := ref.WorkID, loaded.view.Work.ReadRevision
	keys := []string{
		GrantKey(workID, 2),
		postgresReplicationWriterFenceKey(workID),
		postgresReplicationWriterFenceObservationKey(workID),
		ReceiptKey(workID, 2),
	}
	rows, err := repository.readExact(ctx, revision, keys...)
	if err != nil {
		return zero, err
	}
	defer keyvalue.ClearValues(rows)
	conditions := make([]keyvalue.Condition, len(keys))
	minimum := standby.Revision
	for index, row := range rows {
		if row == nil || row.Key != keys[index] || row.Version != 1 || row.ModRevision <= minimum {
			return zero, invalidPostgresReplicationWriterFence()
		}
		conditions[index] = keyvalue.Condition{Key: keys[index], ModRevision: row.ModRevision}
		minimum = row.ModRevision
	}
	if rows[0].ModRevision != fenceRevision || rows[3].ModRevision > loaded.stateRevision {
		return zero, invalidPostgresReplicationWriterFence()
	}
	parent, err := decode[storedGrant](grantKind, rows[0], keys[0], revision)
	if err != nil || parent != (storedGrant{Attempt: ref, Effect: fence.Effect}) {
		return zero, invalidPostgresReplicationWriterFence()
	}
	native, err := decode[storedReceipt](receiptKind, rows[3], keys[3], revision)
	if err != nil ||
		native != (storedReceipt{Attempt: ref, Report: Report{GrantRevision: fenceRevision, Receipt: fence}}) {
		return zero, invalidPostgresReplicationWriterFence()
	}
	cutoff := postgresReplicationWriterFenceDeadline(loaded)
	saved, admissionRevision, err := openPostgresReplicationWriterFence(ref, revision, rows[1], nil, nil, cutoff, at)
	if err != nil {
		return zero, err
	}
	intent, err := change.NewPostgresReplicationWriterFenceIntent(fence.Effect, fenceRevision, standby.Standby,
		standby.Revision, saved.Preflight.Intent.Binding)
	if err != nil || intent.Binding.Mode != loaded.state.Plan.Mode ||
		!validStoredPostgresReplicationWriterFencePreflight(saved, intent, standby.ObservationAt) {
		return zero, invalidPostgresReplicationWriterFence()
	}
	serving, err := repository.readPostgresReplicationWriterFenceServingGuards(ctx, revision, saved.ServingGuards)
	if err != nil {
		return zero, err
	}
	guards, err := JoinPostgresCredentialReadConditions(standby.Conditions, serving, conditions)
	if err != nil {
		return zero, err
	}
	admission := PreparedPostgresReplicationWriterFence{Standby: standby.Standby, ReplayRevision: admissionRevision,
		Grant: saved.grant(admissionRevision, true)}
	if saved.Recovery != (change.PostgresReplicationWriterFenceGrantRecovery{}) {
		history, err := repository.PreparePostgresReplicationCutoff(ctx, ref, revision, fenceRevision, nil, at)
		if err != nil || history.recoveryFence == nil || history.recoveryFence.Grant != admission.Grant ||
			history.recoveryFence.IsolationRevision != rows[2].ModRevision {
			return zero, invalidPostgresReplicationWriterFence()
		}
		guards, err = joinPostgresCredentialReadConditionsWithin(
			keyvalue.MaximumDirectPostgresRestoreOperationsPerArm, guards, history.Change.Conditions)
		if err != nil {
			return zero, err
		}
	}
	prepared, err := openPostgresReplicationWriterFenceObservation(ref, revision, rows[2], admission, guards, nil, at)
	if err != nil || prepared.Evidence != fence.Proof {
		return zero, invalidPostgresReplicationWriterFence()
	}
	return prepared, nil
}
