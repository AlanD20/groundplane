package backupruntime

import (
	"context"
	"errors"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/infra/docker/composehelper"
	"github.com/AlanD20/groundplane/internal/infra/docker/instancestage"
	"github.com/AlanD20/groundplane/internal/infra/docker/pginstancebackup"
	"google.golang.org/protobuf/proto"
)

// TransferPostgresLogicalCandidateStorage opens the committed shutdown and its
// exact import before moving any data. Only the reviewed candidate owns the
// destination. The predecessor stays in its own volume.
func TransferPostgresLogicalCandidateStorage(
	ctx context.Context,
	bound executionplan.BoundBackingChange,
	request pginstancebackup.LogicalRestoreCandidateRequest,
	volumeRoot string,
	dependencies PostgresInstanceCandidateDependencies,
) (_ pginstancebackup.RestoreCandidateTransfer, resultErr error) {
	var zero pginstancebackup.RestoreCandidateTransfer
	shutdown, target, confirm, err := readLogicalPostgresTransfer(ctx, bound, request, volumeRoot, dependencies)
	if err != nil {
		return zero, err
	}
	stage, err := dependencies.Stages.Open(ctx, request.Stage)
	if err != nil {
		return zero, err
	}
	defer func() { resultErr = errors.Join(resultErr, stage.Close()) }()
	return dependencies.Postgres.TransferLogicalRestoreCandidateStorage(ctx, request, shutdown, target, stage, confirm)
}

// RetirePostgresLogicalCandidateStage removes only the private helper and its
// remaining dump after durable and physical readback of the exact dormant
// candidate. The same proof is required when the private stage is already gone.
func RetirePostgresLogicalCandidateStage(
	ctx context.Context,
	bound executionplan.BoundBackingChange,
	request pginstancebackup.LogicalRestoreCandidateRequest,
	volumeRoot string,
	dependencies PostgresInstanceCandidateDependencies,
	requireDormant func(context.Context, pginstancebackup.RestoreCandidateTransfer) error,
) error {
	if requireDormant == nil {
		return invalidPostgresInstanceCandidate()
	}
	shutdown, target, confirm, err := readLogicalPostgresTransfer(ctx, bound, request, volumeRoot, dependencies)
	if err != nil {
		return err
	}
	require := func(ctx context.Context, transfer pginstancebackup.RestoreCandidateTransfer) error {
		if err := confirm(ctx); err != nil {
			return err
		}
		return requireDormant(ctx, transfer)
	}
	storage := shutdown.Verified.Runtime.Storage
	stage, err := dependencies.Stages.OpenPostgresRestoreRecovery(
		ctx,
		request.Stage,
		storage.PayloadDevice,
		storage.PayloadInode,
	)
	if err != nil {
		return err
	}
	err = removeLogicalPostgresCandidateStage(ctx, request, shutdown, target, stage, dependencies, require)
	if stage.Stage != nil {
		err = errors.Join(err, stage.Stage.Close())
	}
	if err != nil {
		return err
	}
	remaining, err := dependencies.Stages.OpenPostgresRestoreRecovery(
		ctx,
		request.Stage,
		storage.PayloadDevice,
		storage.PayloadInode,
	)
	if err != nil {
		return err
	}
	if remaining.Stage != nil {
		return errors.Join(invalidPostgresInstanceCandidate(), remaining.Stage.Close())
	}
	return dependencies.Postgres.RetireLogicalRestorePrivateCandidate(
		ctx,
		request,
		shutdown,
		target,
		remaining,
		require,
	)
}

func removeLogicalPostgresCandidateStage(ctx context.Context, request pginstancebackup.LogicalRestoreCandidateRequest,
	shutdown pginstancebackup.LogicalRestoreCandidateShutdown, target pginstancebackup.RestoreCandidateVolumeTarget,
	stage instancestage.PostgresRestoreRecovery, dependencies PostgresInstanceCandidateDependencies,
	requireDormant func(context.Context, pginstancebackup.RestoreCandidateTransfer) error,
) error {
	if err := dependencies.Postgres.RetireLogicalRestorePrivateCandidate(ctx, request, shutdown, target, stage, requireDormant); err != nil {
		return err
	}
	if stage.Stage == nil {
		return nil
	}
	if stage.PayloadPresent {
		if err := pginstancebackup.RequireAdoptedRestoreSourceMoved(ctx, stage.Stage); err != nil {
			return err
		}
	}
	return dependencies.Stages.RemovePostgresRestoreRecovery(ctx, stage)
}

func readLogicalPostgresTransfer(
	ctx context.Context,
	bound executionplan.BoundBackingChange,
	request pginstancebackup.LogicalRestoreCandidateRequest,
	volumeRoot string,
	dependencies PostgresInstanceCandidateDependencies,
) (pginstancebackup.LogicalRestoreCandidateShutdown, pginstancebackup.RestoreCandidateVolumeTarget, func(context.Context) error, error) {
	var noShutdown pginstancebackup.LogicalRestoreCandidateShutdown
	var noTarget pginstancebackup.RestoreCandidateVolumeTarget
	if ctx == nil || dependencies.Stages == nil || dependencies.Postgres == nil || dependencies.Lookup == nil ||
		dependencies.LookupRecovery == nil || dependencies.LookupShutdown == nil {
		return noShutdown, noTarget, nil, invalidPostgresInstanceCandidate()
	}
	if err := validateLogicalPostgresCandidateAuthority(bound, request.Attempt, request.Effect, request.GrantRevision, time.Now()); err != nil {
		return noShutdown, noTarget, nil, err
	}
	target, predecessor, err := logicalPostgresTransferTarget(bound, volumeRoot)
	if err != nil {
		return noShutdown, noTarget, nil, err
	}
	launch, err := dependencies.Lookup(ctx)
	if err != nil {
		return noShutdown, noTarget, nil, err
	}
	archived, err := dependencies.LookupRecovery(ctx)
	if err != nil {
		return noShutdown, noTarget, nil, err
	}
	recovered, err := readPostgresLogicalCandidate(request, bound, launch, archived, time.Now().UTC())
	if err != nil {
		return noShutdown, noTarget, nil, err
	}
	if recovered.Runtime.ContainerID == predecessor.ContainerID {
		return noShutdown, noTarget, nil, invalidPostgresInstanceCandidate()
	}
	wire, err := dependencies.LookupShutdown(ctx)
	if err != nil {
		return noShutdown, noTarget, nil, err
	}
	shutdown, err := executionplan.DecodePostgresShutdownObservation(wire)
	if err != nil {
		return noShutdown, noTarget, nil, err
	}
	observed, err := executionplan.DecodePostgresRecoveryObservation(archived)
	if err != nil {
		return noShutdown, noTarget, nil, err
	}
	if err := executionplan.ValidatePostgresShutdownObservation(shutdown, observed, request.Attempt.Deadline, time.Now()); err != nil {
		return noShutdown, noTarget, nil, err
	}
	prior, err := composehelper.InspectPostgresRetainedData(ctx, volumeRoot, predecessor)
	if err != nil {
		return noShutdown, noTarget, nil, err
	}
	storage := recovered.Runtime.Storage
	if (prior.Device == storage.DataDevice && prior.Inode == storage.DataInode) ||
		(bound.ManagedPredecessor != nil && backingchange.PostgresStorageIdentity(prior) != bound.ManagedPredecessor.PrimaryStorage) {
		return noShutdown, noTarget, nil, invalidPostgresInstanceCandidate()
	}
	confirm := func(ctx context.Context) error {
		retained, err := dependencies.LookupShutdown(ctx)
		if err != nil {
			return err
		}
		if !proto.Equal(wire, retained) {
			return invalidPostgresInstanceCandidate()
		}
		current, err := composehelper.InspectPostgresRetainedData(ctx, volumeRoot, predecessor)
		if err != nil {
			return err
		}
		if current != prior {
			return invalidPostgresInstanceCandidate()
		}
		return ctx.Err()
	}
	return pginstancebackup.LogicalRestoreCandidateShutdown{Verified: recovered, FinishedAt: shutdown.FinishedAt,
		ControlSHA256: shutdown.ControlSHA256}, target, confirm, nil
}

func logicalPostgresTransferTarget(bound executionplan.BoundBackingChange, volumeRoot string) (
	pginstancebackup.RestoreCandidateVolumeTarget, backingchange.FenceTarget, error,
) {
	var noTarget pginstancebackup.RestoreCandidateVolumeTarget
	var noPrior backingchange.FenceTarget
	if bound.Plan.Mode == backingchange.Managed {
		if bound.ManagedPredecessor == nil || bound.ManagedPredecessor.Validate() != nil {
			return noTarget, noPrior, invalidPostgresInstanceCandidate()
		}
		target, err := managedPostgresCandidateTransferTarget(bound, volumeRoot)
		prior := bound.ManagedPredecessor.Primary
		if err != nil {
			return noTarget, noPrior, err
		}
		if prior.DataVolumeID != target.PriorVolumeID || prior.DataVolumeKey != target.PriorComposeKey {
			return noTarget, noPrior, invalidPostgresInstanceCandidate()
		}
		return target, prior, nil
	}
	if bound.Prior == nil {
		return noTarget, noPrior, invalidPostgresInstanceCandidate()
	}
	target, err := postgresCandidateTransferTarget(bound, volumeRoot)
	if err != nil {
		return noTarget, noPrior, err
	}
	return target, bound.Prior.Target, nil
}
