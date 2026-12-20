package pginstancebackup

import (
	"context"
	"crypto/sha256"
	"time"
)

type LogicalRestoreCandidateShutdown struct {
	Verified      LogicalRestoreCandidateResult
	FinishedAt    time.Time
	ControlSHA256 [sha256.Size]byte
}

// ShutdownLogicalRestoreCandidate obtains exact stopped-container and control
// data evidence. Authorization must be the durable readback of the private
// import and approved consumer access, before host custody may change.
func (executor *RestoreExecutor) ShutdownLogicalRestoreCandidate(
	ctx context.Context,
	request LogicalRestoreCandidateRequest,
	verified LogicalRestoreCandidateResult,
	authorize func(context.Context, LogicalRestoreCandidateResult) error,
) (LogicalRestoreCandidateShutdown, error) {
	var zero LogicalRestoreCandidateShutdown
	if ctx == nil || executor == nil || authorize == nil {
		return zero, invalidLogicalRestoreCandidate()
	}
	ctx, cancel := context.WithDeadline(ctx, request.Attempt.Deadline)
	defer cancel()
	private, expected, err := request.open(ctx)
	if err != nil {
		return zero, err
	}
	start, runtime := verified.Start, verified.Runtime
	if err := validateLogicalRestoreResult(private, expected, verified); err != nil {
		return zero, err
	}
	logical := request.Artifact.GetPostgresLogicalReplacement()
	program := logicalRestoreProgram(logical.GetDatabaseName(), logical.GetDatabaseRole())
	engine := &executor.runtime
	observed, err := engine.observeLogicalRestoreCandidate(ctx, private, start, program)
	if err != nil {
		return zero, err
	}
	if !observed.State.StartedAt.Equal(runtime.StartedAt) {
		return zero, invalidLogicalRestoreCandidate()
	}
	if err := authorize(ctx, verified); err != nil {
		return zero, err
	}
	if observed.State.Running {
		if err := engine.stopLogicalRestoreCandidate(ctx, private, start, runtime, program); err != nil {
			return zero, err
		}
	}
	stopped, err := engine.observeLogicalRestoreCandidate(ctx, private, start, program)
	if err != nil {
		return zero, err
	}
	if !cleanRestoreCandidateExit(stopped.State, runtime.StartedAt) {
		return zero, invalidLogicalRestoreCandidate()
	}
	control, err := engine.restoreShutdownControl(ctx, private)
	if err != nil {
		return zero, err
	}
	after, err := engine.observeLogicalRestoreCandidate(ctx, private, start, program)
	if err != nil {
		return zero, err
	}
	if !cleanRestoreCandidateExit(after.State, runtime.StartedAt) ||
		!after.State.FinishedAt.Equal(stopped.State.FinishedAt) {
		return zero, invalidLogicalRestoreCandidate()
	}
	return LogicalRestoreCandidateShutdown{
		Verified:      verified,
		FinishedAt:    after.State.FinishedAt,
		ControlSHA256: control,
	}, nil
}

func (executor *Executor) stopLogicalRestoreCandidate(ctx context.Context, request RestoreCandidateRequest,
	start LogicalRestoreCandidateStart, runtime RestoreCandidateEvidence, program []string,
) error {
	storage, err := executor.restoreCandidateStorage(ctx, request, start.Launch)
	if err != nil {
		return err
	}
	if storage != runtime.Storage {
		return invalidLogicalRestoreCandidate()
	}
	observed, err := executor.observeLogicalRestoreCandidate(ctx, request, start, program)
	if err != nil {
		return err
	}
	if !observed.State.Running || observed.State.Status != "running" ||
		!observed.State.StartedAt.Equal(runtime.StartedAt) {
		return invalidLogicalRestoreCandidate()
	}
	_, err = executor.docker(ctx, cleanupTime, "stop isolated logical restore candidate", "container", "stop",
		"--signal=SIGINT", "--time=25", start.Launch.ContainerID)
	return err
}

func validateLogicalRestoreResult(
	request RestoreCandidateRequest,
	expected LogicalRestoreCandidateStart,
	verified LogicalRestoreCandidateResult,
) error {
	start, runtime, storage := verified.Start, verified.Runtime, verified.Runtime.Storage
	if start.GrantRevision != expected.GrantRevision || start.Effect != expected.Effect ||
		start.AttemptID != expected.AttemptID ||
		start.Executor != expected.Executor ||
		start.Artifact != expected.Artifact ||
		start.CandidateVolume != expected.CandidateVolume ||
		start.SourceBytes != expected.SourceBytes ||
		start.SourceSHA256 != expected.SourceSHA256 ||
		start.StageInode == 0 ||
		start.Launch.PointID != request.PointID ||
		start.Launch.StageVolumeName != request.Stage.VolumeName() ||
		!validContainerID(start.Launch.ContainerID) ||
		runtime.ContainerID != start.Launch.ContainerID ||
		runtime.ImageID != request.ImageID ||
		runtime.StartedAt.IsZero() ||
		runtime.CatalogSHA256 == ([sha256.Size]byte{}) ||
		runtime.ServerVersion == "" ||
		verified.ToolVersion == "" ||
		storage.Stage != request.Stage ||
		storage.DockerVolume != start.Launch.StageVolumeName ||
		storage.DataDirectory != restoreDataDirectory ||
		storage.PayloadDevice != start.StageDevice ||
		storage.PayloadInode != start.StageInode ||
		storage.DataDevice != storage.PayloadDevice ||
		storage.DataInode == 0 ||
		storage.DataInode == storage.PayloadInode {
		return invalidLogicalRestoreCandidate()
	}
	return nil
}
