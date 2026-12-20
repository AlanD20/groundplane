package backingchange

import (
	"context"
	"slices"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
)

type InterruptedPostgresReplicationStorageTransfer struct {
	Shutdown              InterruptedPostgresReplicationPrivateShutdown
	Grant                 change.PostgresReplicationStorageTransferGrant
	GrantEvidence         workexecution.Input
	GrantActor            workexecution.Identity
	GrantScopeSHA256      string
	Observation           change.PostgresReplicationStorageTransferObservation
	ObservationRevision   int64
	ObservationEvidence   workexecution.Input
	ObservationRecordedAt time.Time
	Conditions            []keyvalue.Condition
	deliveryGuards        []keyvalue.Condition
	observationRecovery   *storedPostgresReplicationEffectRecovery
}

// ReadInterruptedPostgresReplicationStorageTransfer opens the exact clean
// private shutdown and storage custody history under pending EnableCandidate.
func (repository *Repository) ReadInterruptedPostgresReplicationStorageTransfer(ctx context.Context,
	ref AttemptRef, revision int64, actor workexecution.Identity, at time.Time,
) (InterruptedPostgresReplicationStorageTransfer, error) {
	return repository.readInterruptedPostgresReplicationStorageTransfer(
		ctx,
		ref,
		revision,
		actor,
		at,
		interruptedPostgresThroughStorageTransfer,
	)
}

func (repository *Repository) readInterruptedPostgresReplicationStorageTransfer(
	ctx context.Context,
	ref AttemptRef,
	revision int64,
	actor workexecution.Identity,
	at time.Time,
	stage interruptedPostgresActivationReadStage,
) (InterruptedPostgresReplicationStorageTransfer, error) {
	var zero InterruptedPostgresReplicationStorageTransfer
	shutdown, err := repository.readInterruptedPostgresReplicationPrivateShutdown(ctx, ref, revision, actor, at, stage)
	if err != nil {
		return zero, err
	}
	if shutdown.ObservationRevision <= shutdown.Grant.Revision || shutdown.ObservationEvidence.Validate() != nil {
		return zero, invalidPostgresReplicationStorageTransfer()
	}
	loaded, err := repository.load(ctx, ref, revision)
	if err != nil {
		return zero, err
	}
	keys := []string{
		postgresReplicationStorageTransferKey(ref.WorkID),
		postgresReplicationStorageTransferObservationKey(ref.WorkID),
	}
	rows, err := repository.readExact(ctx, revision, keys...)
	if err != nil {
		return zero, err
	}
	defer keyvalue.ClearValues(rows)
	result := InterruptedPostgresReplicationStorageTransfer{Shutdown: shutdown}
	if err := result.openInterruptedStorageTransferGrant(ref, loaded, rows[0], at); err != nil {
		return zero, err
	}
	if err := result.openInterruptedStorageTransferObservation(ref, loaded, rows[1], at); err != nil {
		return zero, err
	}
	result.Conditions, err = joinPostgresCredentialReadConditionsWithin(
		keyvalue.MaximumDirectPostgresRestoreOperationsPerArm,
		shutdown.Conditions,
		[]keyvalue.Condition{{Key: keys[0], ModRevision: result.Grant.Revision},
			{Key: keys[1], ModRevision: result.ObservationRevision}},
	)
	if err != nil {
		return zero, err
	}
	result.deliveryGuards = slices.Clone(result.Conditions)
	return result, nil
}

func (scope *InterruptedPostgresReplicationStorageTransfer) openInterruptedStorageTransferGrant(ref AttemptRef,
	loaded snapshot, row *keyvalue.KeyValue, at time.Time,
) error {
	if row == nil {
		return nil
	}
	shutdown := scope.Shutdown
	saved, err := decode[storedPostgresReplicationStorageTransfer](postgresReplicationStorageTransferKind, row,
		postgresReplicationStorageTransferKey(ref.WorkID), loaded.view.Work.ReadRevision)
	if err != nil || row.Version != 1 || row.ModRevision <= shutdown.ObservationRevision || saved.Attempt != ref ||
		saved.ShutdownRevision != shutdown.ObservationRevision || saved.ShutdownEvidence != shutdown.ObservationEvidence ||
		saved.AdmittedAt.Before(shutdown.ObservationRecordedAt) || saved.AdmittedAt.After(at) {
		return invalidPostgresReplicationStorageTransfer()
	}
	expires := saved.AdmittedAt.Add(change.PostgresReplicationStorageTransferWindow)
	fence := shutdown.Promotion.WriterFence
	if saved.Recovery == nil {
		if shutdown.observationRecovery != nil ||
			!saved.ExpiresAt.Equal(
				minPostgresReplicationBridgeDeadline(expires, postgresReplicationWriterFenceDeadline(loaded)),
			) {
			return invalidPostgresReplicationStorageTransfer()
		}
		scope.GrantActor = ref.Executor
	} else {
		if !saved.Recovery.valid(ref, loaded, row.ModRevision, fence.Replacement) ||
			saved.AdmittedAt.Before(fence.Forward.Deadline) || !saved.ExpiresAt.Equal(expires) {
			return invalidPostgresReplicationStorageTransfer()
		}
		scope.GrantActor, scope.GrantScopeSHA256 = saved.Recovery.Actor, saved.Recovery.ScopeSHA256
	}
	scope.Grant = change.PostgresReplicationStorageTransferGrant{
		ShutdownGrant:    shutdown.Grant,
		Shutdown:         shutdown.Observation,
		ShutdownRevision: shutdown.ObservationRevision,
		Revision:         row.ModRevision,
		AdmittedAt:       saved.AdmittedAt,
		ExpiresAt:        saved.ExpiresAt,
		Replay:           true,
	}
	if scope.Grant.Validate() != nil {
		return invalidPostgresReplicationStorageTransfer()
	}
	scope.GrantEvidence = evidence(row.Value, shutdown.Promotion.Stage.Plan)
	return nil
}

func (scope *InterruptedPostgresReplicationStorageTransfer) openInterruptedStorageTransferObservation(ref AttemptRef,
	loaded snapshot, row *keyvalue.KeyValue, at time.Time,
) error {
	if row == nil {
		return nil
	}
	saved, err := decode[storedPostgresReplicationStorageTransferObservation](
		postgresReplicationStorageTransferObservationKind,
		row,
		postgresReplicationStorageTransferObservationKey(ref.WorkID),
		loaded.view.Work.ReadRevision,
	)
	if err != nil || row.Version != 1 || scope.Grant.Revision == 0 || row.ModRevision <= scope.Grant.Revision ||
		saved.Attempt != ref ||
		saved.RecordedAt.After(at) ||
		!freshPostgresReplicationStandbyObservation(
			saved.Observation.ObservedAt,
			scope.Grant.AdmittedAt,
			saved.RecordedAt,
		) ||
		saved.RecordedAt.Sub(saved.Observation.ObservedAt) > postgresReplicationWriterFencePreflightAge {
		return invalidPostgresReplicationStorageTransfer()
	}
	if saved.Recovery != nil {
		fence := scope.Shutdown.Promotion.WriterFence
		if !saved.Recovery.valid(ref, loaded, row.ModRevision, fence.Replacement) ||
			saved.Observation.ObservedAt.Before(fence.Forward.Deadline) {
			return invalidPostgresReplicationStorageTransfer()
		}
	} else if scope.GrantScopeSHA256 != "" {
		return invalidPostgresReplicationStorageTransfer()
	}
	scope.ObservationEvidence, err = saved.Observation.Reference(scope.Grant)
	if err != nil {
		return err
	}
	scope.Observation, scope.ObservationRevision, scope.ObservationRecordedAt, scope.observationRecovery =
		saved.Observation, row.ModRevision, saved.RecordedAt, saved.Recovery
	return nil
}

// ConfirmInterruptedPostgresReplicationStorageTransferDelivery guards
// inspection of the exact reviewed Volume and expected data inode.
func (repository *Repository) ConfirmInterruptedPostgresReplicationStorageTransferDelivery(ctx context.Context,
	scope InterruptedPostgresReplicationStorageTransfer, session []keyvalue.Condition,
) error {
	workID := scope.Shutdown.Promotion.WriterFence.Forward.WorkItemID
	if scope.ObservationRevision != 0 || scope.Shutdown.ObservationRevision <= scope.Shutdown.Grant.Revision ||
		!slices.Equal(scope.Conditions, scope.deliveryGuards) ||
		!slices.Contains(
			scope.deliveryGuards,
			keyvalue.Condition{Key: postgresReplicationStorageTransferKey(workID), ModRevision: scope.Grant.Revision},
		) ||
		!slices.Contains(
			scope.deliveryGuards,
			keyvalue.Condition{Key: postgresReplicationStorageTransferObservationKey(workID)},
		) {
		return invalidPostgresReplicationStorageTransfer()
	}
	guards, err := joinPostgresCredentialReadConditionsWithin(
		keyvalue.MaximumDirectPostgresRestoreOperationsPerArm,
		scope.Conditions,
		session,
	)
	if err != nil {
		return err
	}
	return repository.confirmGrantReplay(ctx, guards, keyvalue.MaximumDirectPostgresRestoreOperationsPerArm)
}
