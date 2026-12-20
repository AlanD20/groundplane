package pginstancebackup

import (
	"context"
	"crypto/sha256"
	"time"
)

// RequireUnadoptedRestoreTarget proves absence of both the descriptor-based
// managed data path and its exact Docker binding. A moved path is always a
// conflict even when the Controller has no adoption checkpoint.
func (executor *RestoreExecutor) RequireUnadoptedRestoreTarget(
	ctx context.Context,
	target RestoreCandidateVolumeTarget,
) error {
	if ctx == nil || target.validate() != nil {
		return restoreTargetConflict()
	}
	if err := requireUnadoptedRestoreDirectory(ctx, target); err != nil {
		return err
	}
	bound, err := executor.runtime.observeRestoreTarget(ctx, target)
	if err != nil {
		return err
	}
	if bound {
		return restoreTargetConflict()
	}
	return requireUnadoptedRestoreDirectory(ctx, target)
}

// RetireStoppedUnadoptedRestoreCandidate validates the original clean stop
// and control output without dispatching a stop or starting a database. The
// Agent must hold the exact stage and recheck the managed destination and
// predecessor through verify immediately before container removal.
func (executor *RestoreExecutor) RetireStoppedUnadoptedRestoreCandidate(
	ctx context.Context,
	request RestoreCandidateRequest,
	launch RestoreCandidateLaunch,
	started, finished time.Time,
	control [sha256.Size]byte,
	verify func(context.Context) error,
) error {
	if ctx == nil || verify == nil || validateRestoreLaunch(request, launch) != nil || started.IsZero() ||
		!finished.After(started) ||
		control == ([sha256.Size]byte{}) {
		return restoreShutdownConflict()
	}
	runtime := &executor.runtime
	confirm := func(ctx context.Context) (bool, error) {
		absent, err := runtime.writerAbsent(ctx, launch.ContainerID)
		if err != nil {
			return false, err
		}
		if absent {
			return true, executor.RequireRestoreCandidateAbsent(ctx, request, launch.ContainerID)
		}
		observed, err := runtime.observeRestoreCandidate(ctx, request, launch)
		if err != nil {
			return false, err
		}
		if !cleanRestoreCandidateExit(observed.State, started) || !observed.State.FinishedAt.Equal(finished) {
			return false, restoreShutdownConflict()
		}
		return false, nil
	}
	if _, err := confirm(ctx); err != nil {
		return err
	}
	current, err := runtime.restoreShutdownControl(ctx, request)
	if err != nil {
		return err
	}
	if current != control {
		return restoreShutdownConflict()
	}
	if err := verify(ctx); err != nil {
		return err
	}
	absent, err := confirm(ctx)
	if err != nil {
		return err
	}
	if !absent {
		if err := runtime.removeWriter(ctx, launch.ContainerID); err != nil {
			return err
		}
	}
	return executor.RequireRestoreCandidateAbsent(ctx, request, launch.ContainerID)
}
