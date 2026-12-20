package pginstancebackup

import (
	"context"
	"crypto/sha256"

	"github.com/AlanD20/groundplane/internal/infra/docker/instancestage"
)

type RestoreCandidateTransferState string

const (
	RestoreCandidateTransferPrivate RestoreCandidateTransferState = "private"
	RestoreCandidateTransferAdopted RestoreCandidateTransferState = "adopted"
)

type RestoreCandidateTransferObservation struct {
	State             RestoreCandidateTransferState
	Transfer          RestoreCandidateTransfer
	DockerVolumeBound bool
}

// ObserveRestoreCandidateTransfer classifies the location of the exact inode
// from a durable clean shutdown. The caller must retain the original stage
// lease. A successfully renamed directory can precede its Docker volume bind.
// An inconsistent or unavailable stage returns an error and no evidence.
func (executor *RestoreExecutor) ObserveRestoreCandidateTransfer(ctx context.Context, request RestoreCandidateRequest,
	launch RestoreCandidateLaunch, shutdown RestoreCandidateShutdown, target RestoreCandidateVolumeTarget,
	stage *instancestage.Stage,
) (RestoreCandidateTransferObservation, error) {
	var zero RestoreCandidateTransferObservation
	if ctx == nil || stage == nil || target.validate() != nil ||
		validateRestoreVerification(request, launch, shutdown.Verified) != nil ||
		shutdown.Verified.Storage.PayloadDevice == 0 || shutdown.ControlSHA256 == ([sha256.Size]byte{}) ||
		!shutdown.FinishedAt.After(shutdown.Verified.StartedAt) ||
		request.Stage.PostgresRestore != (instancestage.PostgresRestoreTarget{VolumeRoot: target.VolumeRoot, VolumeDir: target.AuthorizedVolumeDir}) {
		return zero, restoreShutdownConflict()
	}
	ctx, cancel := context.WithTimeout(ctx, inspectionTime)
	defer cancel()
	stored := shutdown.Verified.Storage
	read := func(ctx context.Context) (RestoreCandidateTransferObservation, error) {
		if err := executor.requireStoppedRestorePrivateCandidate(ctx, request, launch,
			shutdown.Verified.StartedAt, shutdown.FinishedAt, false); err != nil {
			return zero, err
		}
		if err := executor.RequireRestoreVerifierAbsent(ctx, request); err != nil {
			return zero, err
		}
		state, err := observeRestoreTransferData(ctx, target, stage, stored)
		if err != nil {
			return zero, err
		}
		bound, err := executor.runtime.observeRestoreTarget(ctx, target)
		if err != nil {
			return zero, err
		}
		if bound && state != RestoreCandidateTransferAdopted {
			return zero, restoreTargetConflict()
		}
		return RestoreCandidateTransferObservation{
			State: state, DockerVolumeBound: bound,
			Transfer: RestoreCandidateTransfer{
				VolumeID:     target.CandidateVolumeID,
				DockerVolume: restoreManagedVolumeName(target.CandidateVolumeID),
				DataDevice:   stored.DataDevice,
				DataInode:    stored.DataInode,
			},
		}, nil
	}
	before, err := read(ctx)
	if err != nil {
		return zero, err
	}
	after, err := read(ctx)
	if err != nil {
		return zero, err
	}
	if before != after || ctx.Err() != nil {
		return zero, restoreTargetConflict()
	}
	return after, nil
}
