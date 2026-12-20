package pginstancebackup

import (
	"context"
	"errors"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/infra/docker/instancestage"
)

type InterruptedPostgresReplicationSeedStageInput struct {
	InterruptedPostgresReplicationSeedInput
	HelperRemovedRevision int64
	SlotAbsenceRevision   int64
}

// InspectInterruptedPostgresReplicationSeedStage reopens the exact retained
// Environment stage after the Controller has proved helper and Slot absence.
// It verifies the local helper is still absent and classifies only whether the
// payload contains any entries. It neither validates backup data nor removes it.
func (executor *Executor) InspectInterruptedPostgresReplicationSeedStage(ctx context.Context,
	input InterruptedPostgresReplicationSeedStageInput,
) (_ backingchange.PostgresReplicationAdmittedSeedStageObservation, resultErr error) {
	var zero backingchange.PostgresReplicationAdmittedSeedStageObservation
	if ctx == nil || executor == nil ||
		!executor.validInterruptedReplicationSeedInput(input.InterruptedPostgresReplicationSeedInput) ||
		input.HelperRemovedRevision <= input.Admission.Revision ||
		input.SlotAbsenceRevision <= input.HelperRemovedRevision {
		return zero, invalidReplicationSeed()
	}
	ctx, cancel := context.WithTimeout(ctx, inspectionTime)
	defer cancel()
	request := input.Request
	if err := input.ConfirmClaim(ctx, request.Attempt, input.Actor); err != nil {
		return zero, err
	}
	manager, err := instancestage.New()
	if err != nil {
		return zero, err
	}
	defer func() { resultErr = errors.Join(resultErr, manager.Close()) }()
	storage := input.Admission.Launch.StageStorage
	opened, err := manager.OpenPostgresRestoreRecovery(ctx, request.Stage, storage.Device, storage.Inode)
	if err != nil {
		return zero, err
	}
	if opened.Stage != nil {
		defer func() { resultErr = errors.Join(resultErr, opened.Stage.Close()) }()
	}
	if opened.Spec != request.Stage || opened.Stage == nil || !opened.PayloadPresent {
		return zero, invalidReplicationSeed()
	}
	if err := executor.ConfirmInterruptedPostgresReplicationSeedHelperAbsent(ctx, input.InterruptedPostgresReplicationSeedInput); err != nil {
		return zero, err
	}
	directory, device, inode, err := opened.Stage.DuplicateDirectory()
	if err != nil {
		return zero, err
	}
	defer func() { resultErr = errors.Join(resultErr, directory.Close()) }()
	if (backingchange.PostgresStorageIdentity{Device: device, Inode: inode}) != storage {
		return zero, invalidReplicationSeed()
	}
	nonempty, err := interruptedSeedPayloadNonempty(directory)
	if err != nil {
		return zero, err
	}
	if opened.VolumePresent {
		current, err := executor.attestReplicationSeedStage(ctx, request, opened.Stage)
		if err != nil {
			return zero, err
		}
		if current != storage {
			return zero, invalidReplicationSeed()
		}
	}
	operationDevice, operationInode, err := manager.PostgresRestoreRecoveryOperationIdentity(ctx, opened)
	if err != nil {
		return zero, err
	}
	operation := backingchange.PostgresStorageIdentity{Device: operationDevice, Inode: operationInode}
	if !operation.Valid() || operation == storage || operation.Device != storage.Device {
		return zero, invalidReplicationSeed()
	}
	if err := input.ConfirmClaim(ctx, request.Attempt, input.Actor); err != nil {
		return zero, err
	}
	if err := ctx.Err(); err != nil {
		return zero, err
	}
	return backingchange.PostgresReplicationAdmittedSeedStageObservation{
		OperationStorage: operation, StageStorage: storage, VolumePresent: opened.VolumePresent, Nonempty: nonempty,
		HelperRemovedRevision: input.HelperRemovedRevision, SlotAbsenceRevision: input.SlotAbsenceRevision,
		ObservedAt: time.Now().UTC(),
	}, nil
}

// ConfirmInterruptedPostgresReplicationSeedHelperAbsent checks both the exact
// deterministic name and the full admitted ID, including during stage replay.
func (executor *Executor) ConfirmInterruptedPostgresReplicationSeedHelperAbsent(ctx context.Context,
	input InterruptedPostgresReplicationSeedInput,
) error {
	if ctx == nil || executor == nil || !executor.validInterruptedReplicationSeedInput(input) {
		return invalidReplicationSeed()
	}
	helper, err := executor.observeInterruptedSeedDocker(ctx, input)
	if err != nil {
		return err
	}
	if helper.State != backingchange.PostgresReplicationSeedAbsent {
		return invalidReplicationSeed()
	}
	return nil
}
