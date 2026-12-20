package backingchange

import (
	"context"
	"encoding/json"
	"slices"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

// PostgresReplicationWriterFenceRecoveryAuthority reopens the serving binding
// from trusted backing records at the fixed Work revision before any disconnect.
type PostgresReplicationWriterFenceRecoveryAuthority func(context.Context, workqueue.ResumeView,
	change.PostgresReplicationVerifiedStandby) (*PostgresReplicationWriterFenceAuthority, error)

type InterruptedPostgresReplicationWriterFence struct {
	Forward                             workexecution.Attempt
	Replacement                         workexecution.Identity
	Plan                                change.Plan
	Cutover                             change.Cutover
	Standby                             PostgresReplicationVerifiedStandbyEvidence
	SlotReview                          PostgresReplicationSlotReview
	BridgeReview                        change.PostgresReplicationBridgeTopology
	SlotReceipt                         change.PostgresReplicationSlotReceipt
	SlotReceiptRevision                 int64
	SlotReceiptEvidence                 workexecution.Input
	SeedReceipt                         change.PostgresReplicationSeedReceipt
	StandbyCreate                       change.PostgresReplicationStandbyCreateGrant
	TLS                                 change.PostgresReplicationTLSProof
	FenceRevision                       int64
	FenceEvidence                       workexecution.Input
	FenceRecordedAt                     time.Time
	Intent                              change.PostgresReplicationWriterFenceIntent
	Grant                               change.PostgresReplicationWriterFenceGrant
	GrantEvidence                       workexecution.Input
	DisconnectContinuation              *change.PostgresReplicationWriterDisconnectRetryGrant
	DisconnectContinuationEvidence      workexecution.Input
	RestartExclusion                    *PreparedPostgresReplicationWriterRestartExclusion
	Isolation                           change.PostgresReplicationWriterFenceObservation
	IsolationRevision                   int64
	IsolationEvidence                   workexecution.Input
	IsolationRecordedAt                 time.Time
	DrainGrant                          *change.PostgresReplicationWriterDrainGrant
	DrainGrantEvidence                  workexecution.Input
	Drain                               change.PostgresReplicationWriterDrainObservation
	DrainRevision                       int64
	DrainEvidence                       workexecution.Input
	DrainRecordedAt                     time.Time
	RecoveryObservation                 change.PostgresReplicationWriterFenceRecoveryObservation
	RecoveryObservationRevision         int64
	RecoveryObservationEvidence         workexecution.Input
	RecoveryObservationRecordedAt       time.Time
	RecoveryDrainGrant                  *change.PostgresReplicationWriterRecoveryDrainGrant
	RecoveryDrainGrantEvidence          workexecution.Input
	RecoveryDrainPrior                  *change.PostgresReplicationWriterRecoveryDrainGrant
	RecoveryDrainPriorEvidence          workexecution.Input
	RecoveryDrainReceipt                *change.PostgresReplicationWriterRecoveryDrainReceipt
	RecoveryDrainReceiptRevision        int64
	RecoveryDrainReceiptEvidence        workexecution.Input
	RecoveryDrainReceiptRecordedAt      time.Time
	Conditions                          []keyvalue.Condition
	executorRevision                    int64
	recoveryObservationExecutorRevision int64
	isolationOrigin                     change.PostgresReplicationWriterFenceRecoveryObservation
	deliveryGuards                      []keyvalue.Condition
	servingEvidence                     workexecution.Input
	servingGuards                       []keyvalue.Condition
	freshGrantObservation               bool
}

// ReadInterruptedPostgresReplicationWriterFence reopens the original serving
// authority and any admitted disconnect, isolation and writer census while
// FenceOriginal is pending. The replacement acquires no host effect.
func (repository *Repository) ReadInterruptedPostgresReplicationWriterFence(
	ctx context.Context,
	ref AttemptRef,
	revision int64,
	actor workexecution.Identity,
	at time.Time,
	resolve PostgresReplicationWriterFenceRecoveryAuthority,
) (InterruptedPostgresReplicationWriterFence, error) {
	var zero InterruptedPostgresReplicationWriterFence
	interrupted, err := repository.ReadPostgresReplicationInterruption(ctx, ref, revision, actor, at)
	if err != nil {
		return zero, err
	}
	if interrupted.Phase != PostgresReplicationInterruptedFenceOriginal || interrupted.GrantRevision <= 0 ||
		interrupted.GrantRevision != interrupted.CheckpointRevision || at.Before(interrupted.Forward.Deadline) {
		return zero, invalidInterruptedPostgresReplicationWriterFence()
	}
	loaded, err := repository.load(ctx, ref, revision)
	if err != nil {
		return zero, err
	}
	pending, checkpoint := loaded.state.Cutover.Pending, loaded.view.Checkpoint.Record
	if pending == nil || pending.Step != change.FenceOriginal || pending.Sequence != 2 ||
		len(loaded.state.Cutover.Receipts) != 1 ||
		loaded.view.Work.Item.Item.Phase != workexecution.Running ||
		interrupted.Forward.StartedAt == nil ||
		checkpoint == nil ||
		checkpoint.Sequence != 3 ||
		checkpoint.StageID != stageID(loaded.view.Work.Task.Task, change.FenceOriginal) {
		return zero, invalidInterruptedPostgresReplicationWriterFence()
	}
	standby, err := repository.readPostgresReplicationVerifiedStandby(ctx, ref, loaded, at)
	if err != nil {
		return zero, err
	}
	result := InterruptedPostgresReplicationWriterFence{
		Forward:          interrupted.Forward,
		Replacement:      actor,
		Plan:             interrupted.Plan,
		Cutover:          loaded.state.Cutover,
		Standby:          standby,
		FenceRevision:    interrupted.GrantRevision,
		FenceEvidence:    checkpoint.Evidence,
		FenceRecordedAt:  checkpoint.RecordedAt,
		executorRevision: loaded.view.ExecutorRevision,
	}
	result.Conditions, err = JoinPostgresCredentialReadConditions(interrupted.Conditions, standby.Conditions)
	if err != nil {
		return zero, err
	}
	if err := repository.readInterruptedPostgresReplicationWriterFenceAuthority(
		ctx,
		ref,
		loaded,
		&result,
		at,
		resolve,
	); err != nil {
		return zero, err
	}
	result.Conditions, err = repository.requirePostgresReplicationProtectedSetupAbsenceWithin(
		ctx, revision, keyvalue.MaximumDirectPostgresRestoreOperationsPerArm, result.Conditions,
		interruptedPostgresReplicationWriterFenceExclusions(ref.WorkID, actor)...)
	if err != nil {
		return zero, err
	}
	if err := repository.readInterruptedWriterFenceStandbyBundle(ctx, ref, loaded, &result, at); err != nil {
		return zero, err
	}
	if err := repository.readInterruptedPostgresReplicationWriterFenceRecoveryObservation(
		ctx,
		ref,
		revision,
		&result,
		at,
	); err != nil {
		return zero, err
	}
	if err := repository.readPostgresReplicationWriterRecoveryDrain(ctx, ref, revision, &result, at); err != nil {
		return zero, err
	}
	result.deliveryGuards = slices.Clone(result.Conditions)
	return result, nil
}

func (repository *Repository) readInterruptedPostgresReplicationWriterFenceAuthority(
	ctx context.Context,
	ref AttemptRef,
	loaded snapshot,
	scope *InterruptedPostgresReplicationWriterFence,
	at time.Time,
	resolve PostgresReplicationWriterFenceRecoveryAuthority,
) error {
	workID, revision := ref.WorkID, loaded.view.Work.ReadRevision
	keys := []string{
		GrantKey(workID, 2),
		postgresReplicationWriterFenceKey(workID),
		postgresReplicationWriterFenceObservationKey(workID),
		postgresReplicationWriterDrainKey(workID),
		postgresReplicationWriterDrainObservationKey(workID),
	}
	rows, err := repository.readExact(ctx, revision, keys...)
	if err != nil {
		return err
	}
	defer keyvalue.ClearValues(rows)
	guards := make([]keyvalue.Condition, len(keys))
	minimum := scope.Standby.Revision
	for index, row := range rows {
		guards[index].Key = keys[index]
		if row == nil && index > 0 {
			continue
		}
		if row == nil || row.Key != keys[index] || row.Version != 1 ||
			row.ModRevision <= minimum || index != 1 && index != 2 && row.ModRevision >= loaded.view.ExecutorRevision {
			return invalidInterruptedPostgresReplicationWriterFence()
		}
		guards[index].ModRevision = row.ModRevision
		minimum = row.ModRevision
	}
	parent, err := decode[storedGrant](grantKind, rows[0], keys[0], revision)
	if err != nil || rows[0].ModRevision != scope.FenceRevision ||
		parent != (storedGrant{Attempt: ref, Effect: *scope.Cutover.Pending}) ||
		evidence(rows[0].Value, scope.Cutover.Plan) != scope.FenceEvidence {
		return invalidInterruptedPostgresReplicationWriterFence()
	}
	if rows[1] == nil {
		if resolve == nil || rows[2] != nil || rows[3] != nil || rows[4] != nil {
			return invalidInterruptedPostgresReplicationWriterFence()
		}
		authority, err := resolve(ctx, loaded.view, scope.Standby.Standby)
		if err != nil {
			return err
		}
		if authority == nil {
			return invalidInterruptedPostgresReplicationWriterFence()
		}
		if err := repository.bindInterruptedPostgresReplicationWriterFenceServing(ctx, scope, revision,
			authority.Binding, orderedWriterFenceServingGuards(authority.Conditions), guards); err != nil {
			return err
		}
		return repository.readInterruptedWriterDisconnectRetry(ctx, ref, loaded, scope, at)
	}
	cutoff := postgresReplicationWriterFenceDeadline(loaded)
	saved, admissionRevision, err := openPostgresReplicationWriterFence(ref, revision, rows[1], nil, nil, cutoff, at)
	if err != nil {
		return err
	}
	if err := repository.bindInterruptedPostgresReplicationWriterFenceServing(ctx, scope, revision,
		saved.Preflight.Intent.Binding, saved.ServingGuards, guards); err != nil {
		return err
	}
	if (at.Before(saved.ExpiresAt) && saved.Recovery.Actor != scope.Replacement) ||
		!validStoredPostgresReplicationWriterFencePreflight(saved, scope.Intent, scope.FenceRecordedAt) {
		return invalidInterruptedPostgresReplicationWriterFence()
	}
	scope.Grant = saved.grant(admissionRevision, true)
	if err := repository.confirmHistoricalRecoveredWriterFenceAdmission(ctx, ref, loaded, scope, at); err != nil {
		return err
	}
	scope.GrantEvidence = evidence(rows[1].Value, scope.Cutover.Plan)
	if err := repository.readInterruptedWriterDisconnectRetry(ctx, ref, loaded, scope, at); err != nil {
		return err
	}
	if rows[2] == nil {
		if rows[3] != nil || rows[4] != nil {
			return invalidInterruptedPostgresReplicationWriterFence()
		}
		return nil
	}
	admission := PreparedPostgresReplicationWriterFence{
		Standby:        scope.Standby.Standby,
		ReplayRevision: admissionRevision,
		Grant:          scope.Grant,
	}
	isolation, err := openPostgresReplicationWriterFenceObservation(
		ref,
		revision,
		rows[2],
		admission,
		scope.Conditions,
		nil,
		at,
	)
	deadline := minPostgresReplicationBridgeDeadline(scope.Forward.Deadline, loaded.view.Work.Task.Task.Deadline)
	if err != nil || rows[2].ModRevision >= scope.executorRevision &&
		isolation.Observation.Recovery == (change.PostgresReplicationWriterIsolationRecovery{}) {
		return invalidInterruptedPostgresReplicationWriterFence()
	}
	if err := repository.bindInterruptedWriterIsolationOrigin(ctx, ref, revision, scope, isolation, deadline); err != nil {
		return err
	}
	scope.Isolation, scope.IsolationRevision, scope.IsolationEvidence, scope.IsolationRecordedAt =
		isolation.Observation, isolation.ReplayRevision, isolation.Evidence, isolation.RecordedAt
	return scope.openInterruptedPostgresReplicationWriterDrain(ref, loaded, isolation, rows[3], rows[4], at)
}

func (repository *Repository) bindInterruptedPostgresReplicationWriterFenceServing(
	ctx context.Context,
	scope *InterruptedPostgresReplicationWriterFence,
	revision int64,
	binding change.PostgresReplicationWriterFenceBinding,
	servingGuards, phaseGuards []keyvalue.Condition,
) error {
	intent, err := change.NewPostgresReplicationWriterFenceIntent(*scope.Cutover.Pending, scope.FenceRevision,
		scope.Standby.Standby, scope.Standby.Revision, binding)
	if err != nil || intent.Binding.Mode != scope.Plan.Mode {
		return invalidInterruptedPostgresReplicationWriterFence()
	}
	serving, err := repository.readPostgresReplicationWriterFenceServingGuards(ctx, revision, servingGuards)
	if err != nil {
		return err
	}
	servingProof, err := writerFenceRecoveryServingEvidence(serving, scope.Cutover.Plan)
	if err != nil {
		return err
	}
	scope.Intent, scope.servingEvidence, scope.servingGuards = intent, servingProof, serving
	scope.Conditions, err = JoinPostgresCredentialReadConditions(scope.Conditions, phaseGuards, serving)
	return err
}

func writerFenceRecoveryServingEvidence(
	guards []keyvalue.Condition,
	plan workexecution.Input,
) (workexecution.Input, error) {
	serialized, err := json.Marshal(guards)
	if err != nil {
		return workexecution.Input{}, invalidInterruptedPostgresReplicationWriterFence()
	}
	return evidence(serialized, plan), nil
}

func interruptedPostgresReplicationWriterFenceExclusions(workID string, actor workexecution.Identity) []string {
	keys := []string{
		ReceiptKey(workID, 2), GrantKey(workID, 3), ReceiptKey(workID, 3), GrantKey(workID, 4), ReceiptKey(workID, 4),
		GrantKey(workID, 5), ReceiptKey(workID, 5), GrantKey(workID, 6), ReceiptKey(workID, 6),
		postgresReplicationCutoffKey(workID), postgresReplicationReplayKey(workID),
		postgresReplicationPrivatePromotionKey(workID), postgresReplicationPrivatePromotionObservationKey(workID),
		postgresReplicationPrivateShutdownKey(workID), postgresReplicationPrivateShutdownObservationKey(workID),
		postgresReplicationStorageTransferKey(workID), postgresReplicationStorageTransferObservationKey(workID),
		postgresReplicationServingCreateKey(workID), postgresReplicationServingCreatedKey(workID),
		postgresReplicationServingStartKey(workID), postgresReplicationServingStartedKey(workID),
		postgresReplicationEnableCandidateKey(workID), postgresReplicationDirectEndpointKey(workID),
		postgresReplicationVerifiedServingKey(workID), postgresReplicationOriginalRetirementKey(workID),
		postgresReplicationOriginalRetiredKey(workID), postgresReplicationReplacementRestartKey(workID),
		postgresReplicationReplacementRestartedKey(workID), postgresReplicationPublicationKey(workID),
		postgresReplicationStandbyRecoveryObservationKey(workID, actor), postgresReplicationStandbyStopKey(workID),
		postgresReplicationStandbyStoppedKey(workID), postgresReplicationStandbyRemovalKey(workID),
		postgresReplicationStandbyRemovedKey(workID), postgresReplicationStandbyAccessRetirementKey(workID),
		postgresReplicationStandbyAccessRetiredKey(workID), postgresReplicationEmptyPreparationKey(workID),
		postgresReplicationProtectedSourceUndoKey(
			workID,
		), postgresReplicationWALUndoKey(workID), postgresReplicationWALRestoredKey(workID),
	}
	return append(keys, postgresReplicationBridgeCleanupKeys(workID)...)
}

func invalidInterruptedPostgresReplicationWriterFence() error {
	return conflict(
		"PostgreSQL writer fence recovery requires its original admitted disconnect and an unchanged pre-cutoff boundary",
	)
}
