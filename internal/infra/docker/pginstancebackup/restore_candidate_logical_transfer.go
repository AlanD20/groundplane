package pginstancebackup

import (
	"context"
	"crypto/sha256"
	"time"

	"github.com/AlanD20/groundplane/internal/infra/docker/instancestage"
)

// TransferLogicalRestoreCandidateStorage installs only the exact privately
// imported inode. A replay can confirm the completed rename, but it never
// creates a second cluster or adopts an occupied destination.
func (executor *RestoreExecutor) TransferLogicalRestoreCandidateStorage(
	ctx context.Context,
	request LogicalRestoreCandidateRequest,
	shutdown LogicalRestoreCandidateShutdown,
	target RestoreCandidateVolumeTarget,
	stage *instancestage.Stage,
	confirmAuthority func(context.Context) error,
) (RestoreCandidateTransfer, error) {
	var zero RestoreCandidateTransfer
	if ctx == nil || executor == nil || stage == nil || confirmAuthority == nil {
		return zero, invalidLogicalRestoreCandidate()
	}
	ctx, cancel := context.WithDeadline(ctx, request.Attempt.Deadline)
	defer cancel()
	private, err := openLogicalTransfer(ctx, request, shutdown, target)
	if err != nil {
		return zero, err
	}
	if err := confirmAuthority(ctx); err != nil {
		return zero, err
	}
	if err := executor.requireStoppedLogicalRestore(ctx, request, private, shutdown); err != nil {
		return zero, err
	}
	engine := &executor.runtime
	bound, err := engine.observeRestoreTarget(ctx, target)
	if err != nil {
		return zero, err
	}
	storage := shutdown.Verified.Runtime.Storage
	if err := transferRestoreData(ctx, target, stage, storage, func(ctx context.Context) error {
		// The callback runs only while the data inode is still in the stage.
		if bound {
			return restoreTargetConflict()
		}
		control, err := engine.restoreShutdownControl(ctx, private)
		if err != nil {
			return err
		}
		if control != shutdown.ControlSHA256 {
			return restoreShutdownConflict()
		}
		if err := executor.requireStoppedLogicalRestore(ctx, request, private, shutdown); err != nil {
			return err
		}
		bound, err := engine.observeRestoreTarget(ctx, target)
		if err != nil {
			return err
		}
		if bound {
			return restoreTargetConflict()
		}
		return confirmAuthority(ctx)
	}); err != nil {
		return zero, err
	}
	if err := executor.requireStoppedLogicalRestore(ctx, request, private, shutdown); err != nil {
		return zero, err
	}
	if _, err := engine.observeRestoreTarget(ctx, target); err != nil {
		return zero, err
	}
	return logicalRestoreTransfer(target, storage), nil
}

// RetireLogicalRestorePrivateCandidate removes the exact stopped helper after
// the dormant replacement has claimed the moved inode. The caller retains the
// private stage lease and removes its files only after this returns.
func (executor *RestoreExecutor) RetireLogicalRestorePrivateCandidate(
	ctx context.Context,
	request LogicalRestoreCandidateRequest,
	shutdown LogicalRestoreCandidateShutdown,
	target RestoreCandidateVolumeTarget,
	stage instancestage.PostgresRestoreRecovery,
	requireDormant func(context.Context, RestoreCandidateTransfer) error,
) error {
	if ctx == nil || executor == nil || requireDormant == nil || stage.Spec != request.Stage {
		return invalidLogicalRestoreCandidate()
	}
	private, err := openLogicalTransfer(ctx, request, shutdown, target)
	if err != nil {
		return err
	}
	engine := &executor.runtime
	storage := shutdown.Verified.Runtime.Storage
	bound, err := engine.observeRestoreTarget(ctx, target)
	if err != nil {
		return err
	}
	if !bound {
		return restoreTargetConflict()
	}
	if stage.PayloadPresent {
		if stage.Stage == nil {
			return restoreTargetConflict()
		}
		if err := observeAdoptedRestoreData(ctx, target, stage.Stage, storage); err != nil {
			return err
		}
	}
	if err := requireDormant(ctx, logicalRestoreTransfer(target, storage)); err != nil {
		return err
	}
	container := shutdown.Verified.Start.Launch.ContainerID
	absent, err := engine.writerAbsent(ctx, container)
	if err != nil {
		return err
	}
	if !absent {
		if !stage.VolumePresent || !stage.PayloadPresent {
			return restoreShutdownConflict()
		}
		if err := executor.requireStoppedLogicalRestore(ctx, request, private, shutdown); err != nil {
			return err
		}
		if err := engine.removeWriter(ctx, container); err != nil {
			return err
		}
	}
	remaining, err := engine.findContainer(ctx, logicalRestoreCandidateName(private))
	if err != nil {
		return err
	}
	if remaining != "" {
		return restoreShutdownConflict()
	}
	return ctx.Err()
}

func openLogicalTransfer(
	ctx context.Context,
	request LogicalRestoreCandidateRequest,
	shutdown LogicalRestoreCandidateShutdown,
	target RestoreCandidateVolumeTarget,
) (RestoreCandidateRequest, error) {
	private, expected, err := request.open(ctx)
	if err != nil {
		return RestoreCandidateRequest{}, err
	}
	if err := validateLogicalRestoreResult(private, expected, shutdown.Verified); err != nil {
		return RestoreCandidateRequest{}, err
	}
	plan := request.Plan
	if target.validate() != nil || target.BackingServiceID != plan.BackingProject ||
		target.EnvironmentID != plan.Environment ||
		target.CandidateVolumeID != plan.CandidateVolume ||
		target.PriorVolumeID != plan.PriorVolume ||
		request.ManagedEndpoint != nil && target.PriorComposeKey != request.ManagedEndpoint.OriginalVolumeKey ||
		request.Stage.PostgresRestore != (instancestage.PostgresRestoreTarget{VolumeRoot: target.VolumeRoot, VolumeDir: target.AuthorizedVolumeDir}) ||
		shutdown.Verified.Runtime.Storage.DataDevice == 0 ||
		shutdown.ControlSHA256 == ([sha256.Size]byte{}) ||
		!shutdown.FinishedAt.After(shutdown.Verified.Runtime.StartedAt) ||
		shutdown.FinishedAt.After(time.Now()) ||
		!shutdown.FinishedAt.Before(request.Attempt.Deadline) {
		return RestoreCandidateRequest{}, restoreShutdownConflict()
	}
	return private, nil
}

func (executor *RestoreExecutor) requireStoppedLogicalRestore(
	ctx context.Context,
	request LogicalRestoreCandidateRequest,
	private RestoreCandidateRequest,
	shutdown LogicalRestoreCandidateShutdown,
) error {
	logical := request.Artifact.GetPostgresLogicalReplacement()
	observed, err := executor.runtime.observeLogicalRestoreCandidate(ctx, private, shutdown.Verified.Start,
		logicalRestoreProgram(logical.GetDatabaseName(), logical.GetDatabaseRole()))
	if err != nil {
		return err
	}
	if !cleanRestoreCandidateExit(observed.State, shutdown.Verified.Runtime.StartedAt) ||
		!observed.State.FinishedAt.Equal(shutdown.FinishedAt) {
		return restoreShutdownConflict()
	}
	return ctx.Err()
}

func logicalRestoreTransfer(
	target RestoreCandidateVolumeTarget,
	storage RestoreCandidateStorage,
) RestoreCandidateTransfer {
	return RestoreCandidateTransfer{
		VolumeID:     target.CandidateVolumeID,
		DockerVolume: restoreManagedVolumeName(target.CandidateVolumeID),
		DataDevice:   storage.DataDevice,
		DataInode:    storage.DataInode,
	}
}
