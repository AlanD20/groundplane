package pginstancebackup

import (
	"context"
	"time"
)

// RequireRestoreVerifierAbsent checks the private helper name without needing
// its former volume to be mounted or re-created.
func (executor *RestoreExecutor) RequireRestoreVerifierAbsent(
	ctx context.Context,
	request RestoreCandidateRequest,
) error {
	if err := validateRestoreCandidate(request); err != nil {
		return err
	}
	tool := toolboxRequest{stage: request.Stage, phase: "verify"}
	id, err := executor.runtime.findContainer(ctx, tool.name())
	if err != nil {
		return err
	}
	if id != "" {
		return invalidRestoreVerifier()
	}
	return nil
}

// RetireAdoptedRestorePrivateCandidate removes only the still-stopped isolated
// helper whose data was adopted. The caller verifies the exact stage owner
// and the committed native shutdown and adoption ancestry before calling.
func (executor *RestoreExecutor) RetireAdoptedRestorePrivateCandidate(
	ctx context.Context,
	request RestoreCandidateRequest,
	launch RestoreCandidateLaunch,
	started, finished time.Time,
) error {
	if err := validateRestoreLaunch(request, launch); err != nil {
		return err
	}
	if started.IsZero() || !finished.After(started) {
		return restoreShutdownConflict()
	}
	runtime := &executor.runtime
	absent, err := runtime.writerAbsent(ctx, launch.ContainerID)
	if err != nil {
		return err
	}
	if !absent {
		observed, err := runtime.observeRestoreCandidate(ctx, request, launch)
		if err != nil {
			return err
		}
		if !cleanRestoreCandidateExit(observed.State, started) || !observed.State.FinishedAt.Equal(finished) {
			return restoreShutdownConflict()
		}
		if err := runtime.removeWriter(ctx, launch.ContainerID); err != nil {
			return err
		}
	}
	return executor.RequireRestoreCandidateAbsent(ctx, request, launch.ContainerID)
}
