package backingchange

import (
	"context"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

func (repository *Repository) replayInterruptedPostgresReplicationCutoff(ctx context.Context,
	ref AttemptRef, revision int64, actor workexecution.Identity, row *keyvalue.KeyValue,
	report change.PostgresReplicationWriterFenceRecoveryCutoff, at time.Time,
) (PreparedInterruptedPostgresReplicationCutoff, error) {
	var zero PreparedInterruptedPostgresReplicationCutoff
	key := postgresReplicationCutoffKey(ref.WorkID)
	saved, err := decode[storedPostgresReplicationCutoff](postgresReplicationCutoffKind, row, key, revision)
	if err != nil || saved.Recovery == nil || saved.Recovery.Actor != actor || !saved.recoveredReport().Equal(report) {
		return zero, invalidInterruptedPostgresReplicationWriterFence()
	}
	loaded, err := repository.load(ctx, ref, revision)
	if err != nil {
		return zero, err
	}
	executor := workqueue.ExecutorKey(actor)
	rows, err := repository.readExact(ctx, revision, executor)
	if err != nil {
		return zero, err
	}
	defer keyvalue.ClearValues(rows)
	if loaded.view.ExecutorRevision < saved.Recovery.ExecutorRevision {
		return zero, invalidInterruptedPostgresReplicationWriterFence()
	}
	if _, err := openPostgresCleanupExecutor(rows[0], executor, loaded.view.ExecutorRevision, actor); err != nil {
		return zero, err
	}
	cutoff, err := repository.openRecoveredPostgresReplicationCutoff(ctx, ref, loaded, row, saved, at)
	if err != nil {
		return zero, err
	}
	guards, err := joinPostgresCredentialReadConditionsWithin(
		keyvalue.MaximumDirectPostgresRestoreOperationsPerArm, cutoff.Change.Conditions,
		[]keyvalue.Condition{{Key: executor, ModRevision: loaded.view.ExecutorRevision}})
	if err != nil {
		return zero, err
	}
	result := PreparedInterruptedPostgresReplicationCutoff{
		Change:         workqueue.Change{Conditions: guards},
		Receipt:        cutoff.Receipt,
		Report:         saved.recoveredReport(),
		Evidence:       evidence(row.Value, cutoff.Receipt.Effect.Plan),
		ReplayRevision: cutoff.ReplayRevision,
	}
	result.sealCutoff(ref)
	return result, nil
}

func (repository *Repository) openRecoveredPostgresReplicationCutoff(ctx context.Context, ref AttemptRef,
	loaded snapshot, row *keyvalue.KeyValue, saved storedPostgresReplicationCutoff, at time.Time,
) (PreparedPostgresReplicationCutoff, error) {
	var zero PreparedPostgresReplicationCutoff
	recovery, cutover := saved.Recovery, loaded.state.Cutover
	if recovery == nil || row.Version != 1 || saved.Attempt != ref ||
		saved.FenceRevision != recovery.Basis.FenceRevision || saved.FenceRevision <= 0 ||
		!recovery.Basis.admitsExecutorRevision(recovery.Actor, recovery.ExecutorRevision) ||
		recovery.ExecutorRevision >= row.ModRevision || saved.Report.DrainRevision >= row.ModRevision ||
		len(cutover.Receipts) < 2 || row.ModRevision > loaded.stateRevision || saved.RecordedAt.After(at) ||
		len(saved.Report.Cutoff) == 0 || len(saved.Report.Cutoff) > postgresReplicationCutoffMaxBytes ||
		!validBridgeRetirementActor(ref.Executor, recovery.Actor, recovery.Actor) {
		return zero, invalidInterruptedPostgresReplicationWriterFence()
	}
	standby, err := repository.readPostgresReplicationVerifiedStandby(ctx, ref, loaded, saved.RecordedAt)
	if err != nil {
		return zero, err
	}
	original, err := (change.Cutover{Plan: cutover.Plan, Receipts: cutover.Receipts[:1]}).Begin(loaded.state.Plan)
	if err != nil || original.Pending == nil || original.Pending.Step != change.FenceOriginal {
		return zero, invalidInterruptedPostgresReplicationWriterFence()
	}
	forward := loaded.view.Attempt.Attempt
	if forward.FinishedAt != nil && forward.FinishedAt.Before(saved.RecordedAt) {
		return zero, invalidInterruptedPostgresReplicationWriterFence()
	}
	forward.FinishedAt, forward.Result, forward.Outcome = nil, nil, ""
	scope := InterruptedPostgresReplicationWriterFence{Forward: forward, Replacement: recovery.Actor,
		Plan: loaded.state.Plan, Cutover: original, Standby: standby, FenceRevision: saved.FenceRevision,
		FenceEvidence: recovery.Basis.FenceEvidence, FenceRecordedAt: recovery.Basis.FenceRecordedAt,
		Conditions: standby.Conditions, executorRevision: recovery.ExecutorRevision}
	if err := repository.openRecoveredCutoffFenceHistory(
		ctx,
		ref,
		loaded,
		&scope,
		recovery.Basis,
		saved.RecordedAt,
	); err != nil {
		return zero, err
	}
	revision := loaded.view.Work.ReadRevision
	if err := repository.readInterruptedPostgresReplicationWriterFenceRecoveryObservation(
		ctx,
		ref,
		revision,
		&scope,
		saved.RecordedAt,
	); err != nil {
		return zero, err
	}
	if err := repository.readPostgresReplicationWriterRecoveryDrain(
		ctx,
		ref,
		revision,
		&scope,
		saved.RecordedAt,
	); err != nil {
		return zero, err
	}
	report := saved.recoveredReport()
	drained, drainedRevision, drainedEvidence := scope.DrainedWriterObservation()
	if drainedRevision != report.PriorRevision ||
		!freshPostgresReplicationStandbyObservation(report.ObservedAt, drained.ObservedAt, saved.RecordedAt) ||
		scope.RecoveryDrainGrant != nil && report.ObservedAt.Before(scope.RecoveryDrainGrant.ExpiresAt) ||
		report.Validate(
			scope.Plan,
			scope.Intent.Effect,
			scope.IsolationEvidence,
			drained,
			drainedRevision,
			drainedEvidence,
		) != nil {
		return zero, invalidInterruptedPostgresReplicationWriterFence()
	}
	receipt := change.Receipt{Effect: scope.Intent.Effect, Observed: scope.Intent.Effect.Target,
		Proof: scope.IsolationEvidence, FinalCommit: report.Reference}
	prepared, err := repository.prepareReceipt(
		ctx,
		ref,
		revision,
		Report{Receipt: receipt, GrantRevision: saved.FenceRevision},
		at,
		change.FenceOriginal,
	)
	if err != nil || prepared.ReplayRevision != row.ModRevision || len(prepared.Change.Mutations) != 0 {
		keyvalue.ClearMutationValues(prepared.Change.Mutations)
		return zero, invalidInterruptedPostgresReplicationWriterFence()
	}
	prepared.Change.Conditions, err = joinPostgresCredentialReadConditionsWithin(
		keyvalue.MaximumDirectPostgresRestoreOperationsPerArm, scope.Conditions, prepared.Change.Conditions,
		[]keyvalue.Condition{{Key: row.Key, ModRevision: row.ModRevision}})
	if err != nil {
		return zero, err
	}
	return PreparedPostgresReplicationCutoff{PreparedReceipt: prepared, Receipt: receipt, Report: saved.Report,
		recordedAt: saved.RecordedAt, recoveryFence: &scope}, nil
}

func (repository *Repository) openRecoveredCutoffFenceHistory(
	ctx context.Context,
	ref AttemptRef,
	loaded snapshot,
	scope *InterruptedPostgresReplicationWriterFence,
	expected postgresReplicationWriterFenceRecoveryBasis,
	at time.Time,
) error {
	workID, revision := ref.WorkID, loaded.view.Work.ReadRevision
	keys := []string{GrantKey(workID, 2), postgresReplicationWriterFenceKey(workID),
		postgresReplicationWriterFenceObservationKey(workID), postgresReplicationWriterDrainKey(workID),
		postgresReplicationWriterDrainObservationKey(workID)}
	rows, err := repository.readExact(ctx, revision, keys...)
	if err != nil {
		return err
	}
	defer keyvalue.ClearValues(rows)
	expectedRevisions := []int64{expected.FenceRevision, expected.GrantRevision, expected.IsolationRevision,
		expected.DrainGrantRevision, expected.DrainRevision}
	guards := make([]keyvalue.Condition, len(keys))
	previous := scope.Standby.Revision
	for index, row := range rows {
		mod := expectedRevisions[index]
		guards[index] = keyvalue.Condition{Key: keys[index], ModRevision: mod}
		if index >= 3 && mod == 0 && row == nil {
			continue
		}
		if row == nil || row.Key != keys[index] || row.Version != 1 || row.ModRevision != mod ||
			mod <= previous || mod >= scope.executorRevision &&
			!(index == 2 && expected.IsolationRecovery != (change.PostgresReplicationWriterIsolationRecovery{}) ||
				index == 1 && expected.GrantRecovery != (change.PostgresReplicationWriterFenceGrantRecovery{})) {
			return invalidInterruptedPostgresReplicationWriterFence()
		}
		previous = mod
	}
	effect := *scope.Cutover.Pending
	grant, err := decode[storedGrant](grantKind, rows[0], keys[0], revision)
	if err != nil || grant != (storedGrant{Attempt: ref, Effect: effect}) ||
		evidence(rows[0].Value, scope.Cutover.Plan) != expected.FenceEvidence ||
		scope.FenceRecordedAt.Before(scope.Standby.ObservationAt) ||
		!scope.FenceRecordedAt.Before(scope.Forward.Deadline) {
		return invalidInterruptedPostgresReplicationWriterFence()
	}
	admitted, mod, err := openPostgresReplicationWriterFence(
		ref,
		revision,
		rows[1],
		nil,
		nil,
		postgresReplicationWriterFenceDeadline(loaded),
		at,
	)
	if err != nil || at.Before(admitted.ExpiresAt) {
		return invalidInterruptedPostgresReplicationWriterFence()
	}
	scope.Intent, err = change.NewPostgresReplicationWriterFenceIntent(
		effect,
		scope.FenceRevision,
		scope.Standby.Standby,
		scope.Standby.Revision,
		admitted.Preflight.Intent.Binding,
	)
	if err != nil || scope.Intent.Binding.Mode != scope.Plan.Mode ||
		!validStoredPostgresReplicationWriterFencePreflight(admitted, scope.Intent, scope.FenceRecordedAt) {
		return invalidInterruptedPostgresReplicationWriterFence()
	}
	scope.servingEvidence, err = writerFenceRecoveryServingEvidence(admitted.ServingGuards, scope.Cutover.Plan)
	if err != nil {
		return err
	}
	scope.Grant = admitted.grant(mod, true)
	if err := repository.confirmHistoricalRecoveredWriterFenceAdmission(ctx, ref, loaded, scope, at); err != nil {
		return err
	}
	scope.GrantEvidence = evidence(rows[1].Value, scope.Cutover.Plan)
	if err := repository.readInterruptedWriterDisconnectRetry(ctx, ref, loaded, scope, at); err != nil {
		return err
	}
	isolation, err := openPostgresReplicationWriterFenceObservation(
		ref,
		revision,
		rows[2],
		PreparedPostgresReplicationWriterFence{
			Standby: scope.Standby.Standby, ReplayRevision: mod, Grant: scope.Grant,
		},
		nil,
		nil,
		at,
	)
	if err != nil {
		return invalidInterruptedPostgresReplicationWriterFence()
	}
	deadline := minPostgresReplicationBridgeDeadline(scope.Forward.Deadline, loaded.view.Work.Task.Task.Deadline)
	if err := repository.bindInterruptedWriterIsolationOrigin(ctx, ref, revision, scope, isolation, deadline); err != nil {
		return err
	}
	scope.Isolation, scope.IsolationRevision, scope.IsolationRecordedAt, scope.IsolationEvidence =
		isolation.Observation, isolation.ReplayRevision, isolation.RecordedAt, isolation.Evidence
	if err := scope.openInterruptedPostgresReplicationWriterDrain(
		ref,
		loaded,
		isolation,
		rows[3],
		rows[4],
		at,
	); err != nil {
		return err
	}
	if scope.recoveryObservationBasis() != expected {
		return invalidInterruptedPostgresReplicationWriterFence()
	}
	scope.Conditions, err = joinPostgresCredentialReadConditionsWithin(
		keyvalue.MaximumDirectPostgresRestoreOperationsPerArm, scope.Conditions, guards)
	return err
}
