package pginstancebackup

import (
	"context"
	"crypto/sha256"
	"time"

	"github.com/AlanD20/groundplane/internal/infra/docker/instancestage"
)

// RestoreCandidateAdopted distinguishes positive absence of the adoption path
// and Docker bind from positive presence of both. It does not authenticate a
// present inode. Mixed, foreign or inaccessible evidence leaves both cleanup
// and dormant-record publication blocked.
func (executor *RestoreExecutor) RestoreCandidateAdopted(
	ctx context.Context,
	target RestoreCandidateVolumeTarget,
) (bool, error) {
	if ctx == nil || target.validate() != nil {
		return false, restoreTargetConflict()
	}
	before, err := observeRestoreTargetDirectory(ctx, target)
	if err != nil {
		return false, err
	}
	bound, err := executor.runtime.observeRestoreTarget(ctx, target)
	if err != nil {
		return false, err
	}
	after, err := observeRestoreTargetDirectory(ctx, target)
	if err != nil {
		return false, err
	}
	if before != after || after != bound {
		return false, restoreTargetConflict()
	}
	return bound, nil
}

// ObserveAdoptedRestorePrivateCandidate verifies the exact stopped private
// helper and inode already moved from its stage to the owned Docker bind.
// Its durable clean-control digest was checked before the move. The observer
// does not start a helper, re-run the move, or sync or modify either path.
func (executor *RestoreExecutor) ObserveAdoptedRestorePrivateCandidate(
	ctx context.Context,
	request RestoreCandidateRequest,
	launch RestoreCandidateLaunch,
	started, finished time.Time,
	control [sha256.Size]byte,
	target RestoreCandidateVolumeTarget,
	stage *instancestage.Stage,
	stored RestoreCandidateStorage,
) (RestoreCandidateTransfer, error) {
	var zero RestoreCandidateTransfer
	if ctx == nil || stage == nil || validateRestoreLaunch(request, launch) != nil || target.validate() != nil ||
		started.IsZero() || !finished.After(started) || control == ([sha256.Size]byte{}) || stored.Stage != request.Stage ||
		stored.DockerVolume != launch.StageVolumeName || stored.DataDirectory != restoreDataDirectory || stored.PayloadDevice == 0 ||
		stored.DataDevice != stored.PayloadDevice || stored.PayloadInode == 0 || stored.DataInode == 0 || stored.DataInode == stored.PayloadInode {
		return zero, restoreShutdownConflict()
	}
	if err := executor.requireStoppedRestorePrivateCandidate(ctx, request, launch, started, finished, false); err != nil {
		return zero, err
	}
	if err := executor.RequireRestoreVerifierAbsent(ctx, request); err != nil {
		return zero, err
	}
	bound, err := executor.runtime.observeRestoreTarget(ctx, target)
	if err != nil {
		return zero, err
	}
	if !bound {
		return zero, restoreTargetConflict()
	}
	if err := observeAdoptedRestoreData(ctx, target, stage, stored); err != nil {
		return zero, err
	}
	return RestoreCandidateTransfer{
		VolumeID:     target.CandidateVolumeID,
		DockerVolume: restoreManagedVolumeName(target.CandidateVolumeID),
		DataDevice:   stored.DataDevice,
		DataInode:    stored.DataInode,
	}, nil
}

// RequireStoppedOrRetiredRestorePrivateCandidate allows an exact absence
// replay only after durable adoption was separately established.
func (executor *RestoreExecutor) RequireStoppedOrRetiredRestorePrivateCandidate(
	ctx context.Context,
	request RestoreCandidateRequest,
	launch RestoreCandidateLaunch,
	started, finished time.Time,
) error {
	return executor.requireStoppedRestorePrivateCandidate(ctx, request, launch, started, finished, true)
}

// RequireStoppedRestorePrivateCandidate verifies the exact still-present
// private helper before accepting custody of its adopted data directory.
func (executor *RestoreExecutor) RequireStoppedRestorePrivateCandidate(
	ctx context.Context,
	request RestoreCandidateRequest,
	launch RestoreCandidateLaunch,
	started, finished time.Time,
) error {
	return executor.requireStoppedRestorePrivateCandidate(ctx, request, launch, started, finished, false)
}

func (executor *RestoreExecutor) requireStoppedRestorePrivateCandidate(
	ctx context.Context,
	request RestoreCandidateRequest,
	launch RestoreCandidateLaunch,
	started, finished time.Time,
	allowAbsent bool,
) error {
	if ctx == nil || validateRestoreLaunch(request, launch) != nil || started.IsZero() || !finished.After(started) {
		return restoreShutdownConflict()
	}
	if allowAbsent {
		absent, err := executor.runtime.writerAbsent(ctx, launch.ContainerID)
		if err != nil {
			return err
		}
		if absent {
			return executor.RequireRestoreCandidateAbsent(ctx, request, launch.ContainerID)
		}
	}
	observed, err := executor.runtime.observeRestoreCandidate(ctx, request, launch)
	if err != nil {
		return err
	}
	if !cleanRestoreCandidateExit(observed.State, started) || !observed.State.FinishedAt.Equal(finished) {
		return restoreShutdownConflict()
	}
	return nil
}
