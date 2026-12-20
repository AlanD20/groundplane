package pginstancebackup

import (
	"context"

	"github.com/AlanD20/groundplane/internal/common/imageref"
	"github.com/AlanD20/groundplane/internal/common/runner"
	"github.com/AlanD20/groundplane/internal/infra/docker/instancestage"
	"github.com/AlanD20/groundplane/pkg/errs"
)

// RestoreExecutor operates on private stages and the adopted volume using the
// database and offline tools images sealed by the restore.
type RestoreExecutor struct {
	runtime Executor
}

func NewRestoreExecutor(commands runner.Runner, toolsImage string) (*RestoreExecutor, error) {
	if commands == nil || !imageref.IsDigestPinned(toolsImage) {
		return nil, errs.New(
			errs.KindValidationFailed,
			"postgres restore requires a local execution owner and pinned tools image",
		)
	}
	return &RestoreExecutor{
		runtime: Executor{commands: commands, toolImage: toolsImage, validateStageVolume: instancestage.ValidateVolume},
	}, nil
}

func (executor *RestoreExecutor) PrepareRestoreCandidate(ctx context.Context, request RestoreCandidateRequest,
	record RestoreCandidateRecorder,
) (RestoreCandidateEvidence, error) {
	return executor.runtime.PrepareRestoreCandidate(ctx, request, record)
}

func (executor *RestoreExecutor) ResumeRestoreCandidate(ctx context.Context, request RestoreCandidateRequest,
	launch RestoreCandidateLaunch,
) (RestoreCandidateEvidence, error) {
	return executor.runtime.ResumeRestoreCandidate(ctx, request, launch)
}

func (executor *RestoreExecutor) ShutdownRestoreCandidate(ctx context.Context, request RestoreCandidateRequest,
	launch RestoreCandidateLaunch, verified RestoreCandidateEvidence,
) (RestoreCandidateShutdown, error) {
	return executor.runtime.ShutdownRestoreCandidate(ctx, request, launch, verified)
}

func (executor *RestoreExecutor) TransferRestoreCandidateStorage(
	ctx context.Context,
	request RestoreCandidateRequest,
	launch RestoreCandidateLaunch,
	shutdown RestoreCandidateShutdown,
	target RestoreCandidateVolumeTarget,
	stage *instancestage.Stage,
) (RestoreCandidateTransfer, error) {
	return executor.runtime.TransferRestoreCandidateStorage(ctx, request, launch, shutdown, target, stage)
}
