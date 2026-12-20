package pginstancebackup

import (
	"context"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/infra/docker/instancestage"
)

// TransferPromotedReplicationSeed adopts only the exact stopped data inode.
// The caller rechecks the private container, original writer fence and control
// file. On replay the inode must already be in the approved destination.
func (executor *Executor) TransferPromotedReplicationSeed(
	ctx context.Context,
	request ReplicationSeedRequest,
	stage *instancestage.Stage,
	receipt ReplicationSeedResult,
	target RestoreCandidateVolumeTarget,
	grant backingchange.PostgresReplicationStorageTransferGrant,
	confirm func(context.Context, RestoreCandidateTransferState) error,
) (backingchange.PostgresReplicationStorageTransferObservation, error) {
	var zero backingchange.PostgresReplicationStorageTransferObservation
	if ctx == nil || executor == nil || stage == nil || confirm == nil ||
		grant.Validate() != nil || grant.AdmittedAt.After(time.Now()) || grant.ExpiresAt.After(request.Attempt.Deadline) {
		return zero, invalidReplicationSeed()
	}
	stored, err := replicationSeedTransferStorage(
		request,
		receipt,
		target,
		grant.ShutdownGrant.Promotion.Intent.Standby,
	)
	if err != nil {
		return zero, err
	}
	ctx, cancel, err := executor.replicationSeedContext(ctx, request)
	if err != nil {
		return zero, err
	}
	defer cancel()
	return executor.transferPromotedReplicationSeed(ctx, request, stage, receipt, target, stored, grant, confirm)
}

// ConfirmInterruptedPromotedReplicationSeedTransferSource reopens the exact
// staged inode and proves the managed destination and Docker volume vacant.
func (executor *Executor) ConfirmInterruptedPromotedReplicationSeedTransferSource(
	ctx context.Context,
	request ReplicationSeedRequest,
	stage *instancestage.Stage,
	receipt ReplicationSeedResult,
	target RestoreCandidateVolumeTarget,
	standby backingchange.PostgresReplicationVerifiedStandby,
) error {
	if ctx == nil || !executor.validReplicationSeedStorageReceipt(request, stage, receipt) ||
		executor.validateReplicationSeedRequest(request) != nil || time.Now().Before(request.Attempt.Deadline) {
		return invalidReplicationSeed()
	}
	stored, err := replicationSeedTransferStorage(request, receipt, target, standby)
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(ctx, inspectionTime)
	defer cancel()
	return executor.confirmReplicationTransferState(
		ctx,
		request,
		stage,
		receipt,
		target,
		stored,
		RestoreCandidateTransferPrivate,
		false,
	)
}

// TransferInterruptedPromotedReplicationSeed reopens the stopped boot's
// custody after its original attempt expired. A replay verifies the adopted
// inode and synchronizes its parent directories without renaming it.
func (executor *Executor) TransferInterruptedPromotedReplicationSeed(
	ctx context.Context,
	request ReplicationSeedRequest,
	stage *instancestage.Stage,
	receipt ReplicationSeedResult,
	target RestoreCandidateVolumeTarget,
	grant backingchange.PostgresReplicationStorageTransferGrant,
	confirm func(context.Context, RestoreCandidateTransferState) error,
) (backingchange.PostgresReplicationStorageTransferObservation, error) {
	var zero backingchange.PostgresReplicationStorageTransferObservation
	now := time.Now()
	if ctx == nil || confirm == nil || !executor.validReplicationSeedStorageReceipt(request, stage, receipt) ||
		executor.validateReplicationSeedRequest(request) != nil || grant.Validate() != nil ||
		now.Before(request.Attempt.Deadline) || grant.AdmittedAt.After(now) ||
		grant.Replay && now.Before(grant.ExpiresAt) ||
		!grant.Replay && (grant.AdmittedAt.Before(request.Attempt.Deadline) || !now.Before(grant.ExpiresAt)) {
		return zero, invalidReplicationSeed()
	}
	stored, err := replicationSeedTransferStorage(
		request,
		receipt,
		target,
		grant.ShutdownGrant.Promotion.Intent.Standby,
	)
	if err != nil {
		return zero, err
	}
	ctx, cancel := context.WithTimeout(ctx, 40*time.Second)
	defer cancel()
	return executor.transferPromotedReplicationSeed(ctx, request, stage, receipt, target, stored, grant, confirm)
}

func (executor *Executor) transferPromotedReplicationSeed(
	ctx context.Context,
	request ReplicationSeedRequest,
	stage *instancestage.Stage,
	receipt ReplicationSeedResult,
	target RestoreCandidateVolumeTarget,
	stored RestoreCandidateStorage,
	grant backingchange.PostgresReplicationStorageTransferGrant,
	confirm func(context.Context, RestoreCandidateTransferState) error,
) (backingchange.PostgresReplicationStorageTransferObservation, error) {
	var zero backingchange.PostgresReplicationStorageTransferObservation
	read := func(ctx context.Context, expect RestoreCandidateTransferState) error {
		return executor.confirmReplicationTransferState(ctx, request, stage, receipt, target, stored, expect, false)
	}
	if err := applyPromotedReplicationTransfer(ctx, grant, read, confirm,
		func(ctx context.Context, verify func(context.Context) error) error {
			return transferRestoreData(ctx, target, stage, stored, verify)
		},
		func(ctx context.Context) error { return syncPromotedReplicationTransfer(ctx, target, stage, stored) },
	); err != nil {
		return zero, err
	}
	evidence, err := grant.Shutdown.Reference(grant.ShutdownGrant)
	if err != nil {
		return zero, err
	}
	result := backingchange.PostgresReplicationStorageTransferObservation{
		GrantRevision:    grant.Revision,
		ShutdownEvidence: evidence,
		VolumeID:         target.CandidateVolumeID,
		Data:             receipt.Data,
		ObservedAt:       time.Now().UTC(),
	}
	if err := result.Validate(grant); err != nil {
		return zero, err
	}
	return result, ctx.Err()
}

func applyPromotedReplicationTransfer(ctx context.Context, grant backingchange.PostgresReplicationStorageTransferGrant,
	read, confirm func(context.Context, RestoreCandidateTransferState) error,
	move func(context.Context, func(context.Context) error) error, syncAdopted func(context.Context) error,
) error {
	before := RestoreCandidateTransferPrivate
	if grant.Replay {
		before = RestoreCandidateTransferAdopted
	}
	if err := read(ctx, before); err != nil {
		return err
	}
	if grant.Replay {
		if err := confirm(ctx, RestoreCandidateTransferAdopted); err != nil {
			return err
		}
		if err := syncAdopted(ctx); err != nil {
			return err
		}
	} else {
		transfer, expire := context.WithDeadline(ctx, grant.ExpiresAt)
		defer expire()
		if err := move(transfer, func(ctx context.Context) error {
			if err := read(ctx, RestoreCandidateTransferPrivate); err != nil {
				return err
			}
			return confirm(ctx, RestoreCandidateTransferPrivate)
		}); err != nil {
			return err
		}
	}
	if err := read(ctx, RestoreCandidateTransferAdopted); err != nil {
		return err
	}
	if err := confirm(ctx, RestoreCandidateTransferAdopted); err != nil {
		return err
	}
	return read(ctx, RestoreCandidateTransferAdopted)
}

// ConfirmPromotedReplicationSeedTransfer reopens the exact adopted inode and
// verifies the expected absence or presence of its serving Docker volume.
func (executor *Executor) ConfirmPromotedReplicationSeedTransfer(
	ctx context.Context,
	request ReplicationSeedRequest,
	stage *instancestage.Stage,
	receipt ReplicationSeedResult,
	target RestoreCandidateVolumeTarget,
	grant backingchange.PostgresReplicationStorageTransferGrant,
	transferred backingchange.PostgresReplicationStorageTransferObservation,
	bound bool,
) error {
	if ctx == nil || executor == nil || stage == nil || transferred.Validate(grant) != nil {
		return invalidReplicationSeed()
	}
	stored, err := replicationSeedTransferStorage(
		request,
		receipt,
		target,
		grant.ShutdownGrant.Promotion.Intent.Standby,
	)
	if err != nil {
		return err
	}
	ctx, cancel, err := executor.replicationSeedContext(ctx, request)
	if err != nil {
		return err
	}
	defer cancel()
	return executor.confirmReplicationTransferState(
		ctx,
		request,
		stage,
		receipt,
		target,
		stored,
		RestoreCandidateTransferAdopted,
		bound,
	)
}

// ConfirmInterruptedPromotedReplicationSeedTransfer checks the adopted inode
// and its expected Docker volume after the original attempt expired.
func (executor *Executor) ConfirmInterruptedPromotedReplicationSeedTransfer(
	ctx context.Context,
	request ReplicationSeedRequest,
	stage *instancestage.Stage,
	receipt ReplicationSeedResult,
	target RestoreCandidateVolumeTarget,
	grant backingchange.PostgresReplicationStorageTransferGrant,
	transferred backingchange.PostgresReplicationStorageTransferObservation,
	bound bool,
) error {
	if ctx == nil || !executor.validReplicationSeedStorageReceipt(request, stage, receipt) ||
		executor.validateReplicationSeedRequest(request) != nil || time.Now().Before(request.Attempt.Deadline) ||
		!grant.Replay || transferred.Validate(grant) != nil {
		return invalidReplicationSeed()
	}
	stored, err := replicationSeedTransferStorage(
		request,
		receipt,
		target,
		grant.ShutdownGrant.Promotion.Intent.Standby,
	)
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(ctx, inspectionTime)
	defer cancel()
	return executor.confirmReplicationTransferState(
		ctx,
		request,
		stage,
		receipt,
		target,
		stored,
		RestoreCandidateTransferAdopted,
		bound,
	)
}

func replicationSeedTransferStorage(
	request ReplicationSeedRequest,
	receipt ReplicationSeedResult,
	target RestoreCandidateVolumeTarget,
	standby backingchange.PostgresReplicationVerifiedStandby,
) (RestoreCandidateStorage, error) {
	placement, source := standby.Created.Placement, standby.Preparation.Source.Target
	if target.validate() != nil || request.Attempt.ID != standby.AttemptID ||
		request.Attempt.Input != standby.Preparation.Plan ||
		request.Source != standby.Preparation.Source ||
		receipt.Validate(request.Attempt.ID, request.Source.Storage) != nil ||
		receipt.Launch.SlotReceiptEvidence != request.SlotReceiptEvidence ||
		receipt.Launch.SlotReceiptRevision != request.SlotReceiptRevision ||
		receipt.Launch.CandidateInput != standby.CandidateInput ||
		receipt.Launch.CandidateVolume != standby.CandidateVolume ||
		receipt.Launch.StageStorage != placement.StageStorage ||
		receipt.Launch.StageVolume != placement.StageVolume ||
		receipt.Data != placement.DataStorage ||
		receipt.ManifestSHA256 != placement.ManifestSHA256 ||
		target.BackingServiceID != source.ProjectID ||
		target.EnvironmentID != source.EnvironmentID ||
		target.CandidateVolumeID != standby.CandidateVolume ||
		target.PriorVolumeID != source.DataVolumeID ||
		target.PriorComposeKey != source.DataVolumeKey ||
		request.Stage.PostgresRestore != (instancestage.PostgresRestoreTarget{VolumeRoot: target.VolumeRoot, VolumeDir: target.AuthorizedVolumeDir}) {
		return RestoreCandidateStorage{}, invalidReplicationSeed()
	}
	return RestoreCandidateStorage{
		Stage:         request.Stage,
		DockerVolume:  placement.StageVolume,
		PayloadDevice: placement.StageStorage.Device,
		PayloadInode:  placement.StageStorage.Inode,
		DataDirectory: restoreDataDirectory,
		DataDevice:    placement.DataStorage.Device,
		DataInode:     placement.DataStorage.Inode,
	}, nil
}

func (executor *Executor) confirmReplicationTransferState(
	ctx context.Context,
	request ReplicationSeedRequest,
	stage *instancestage.Stage,
	receipt ReplicationSeedResult,
	target RestoreCandidateVolumeTarget,
	stored RestoreCandidateStorage,
	expect RestoreCandidateTransferState,
	expectBound bool,
) error {
	if err := executor.confirmReplicationSeedContainer(ctx, request, stage, receipt); err != nil {
		return err
	}
	bound, err := executor.observeRestoreTarget(ctx, target)
	if err != nil || bound != expectBound {
		return restoreTargetConflict()
	}
	state, err := observeRestoreTransferData(ctx, target, stage, stored)
	if err != nil || state != expect {
		return restoreTargetConflict()
	}
	return nil
}
