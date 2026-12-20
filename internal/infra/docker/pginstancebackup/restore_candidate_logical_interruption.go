package pginstancebackup

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"strings"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/environmentpath"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/postgres16protocol"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/common/workloadimage"
	"github.com/AlanD20/groundplane/internal/infra/docker/instancestage"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

// ObserveInterruptedLogicalRestoreCandidate inspects only the exact old
// helper and its private stage under a fresh recovery deadline. It does not
// obtain an SQL channel or any authority over the serving primary.
func (executor *RestoreExecutor) ObserveInterruptedLogicalRestoreCandidate(
	ctx context.Context,
	request LogicalRestoreCandidateRequest,
	launch *agentpb.BackingChangeCandidateLaunch,
	launchRevision int64,
	replacement workexecution.Identity,
	stages *instancestage.Manager,
) (_ executionplan.InterruptedPostgresLogicalCandidateObservation, resultErr error) {
	var zero executionplan.InterruptedPostgresLogicalCandidateObservation
	if ctx == nil || executor == nil || stages == nil {
		return zero, invalidLogicalRestoreCandidate()
	}
	private, start, err := openInterruptedLogicalRestoreCandidate(ctx, request, launch, launchRevision, replacement)
	if err != nil {
		return zero, err
	}
	stage, err := stages.OpenPostgresRestoreRecovery(ctx, private.Stage, start.StageDevice, start.StageInode)
	if err != nil {
		return zero, err
	}
	if stage.Stage != nil {
		defer func() { resultErr = errors.Join(resultErr, stage.Stage.Close()) }()
	}
	if stage.Spec != private.Stage {
		return zero, invalidLogicalRestoreCandidate()
	}
	logical := request.Artifact.GetPostgresLogicalReplacement()
	program := logicalRestoreProgram(logical.GetDatabaseName(), logical.GetDatabaseRole())
	engine := &executor.runtime
	first, err := engine.observeInterruptedLogicalRestoreState(ctx, private, start, stage, program)
	if err != nil {
		return zero, err
	}
	final, err := engine.observeInterruptedLogicalRestoreState(ctx, private, start, stage, program)
	if err != nil {
		return zero, err
	}
	if first != final || ctx.Err() != nil {
		return zero, invalidLogicalRestoreCandidate()
	}
	if stage.Stage != nil {
		if _, _, err := stages.PostgresRestoreRecoveryOperationIdentity(ctx, stage); err != nil {
			return zero, err
		}
	} else {
		current, err := stages.OpenPostgresRestoreRecovery(ctx, private.Stage, start.StageDevice, start.StageInode)
		if err != nil {
			return zero, err
		}
		if current.Stage != nil {
			return zero, errors.Join(invalidLogicalRestoreCandidate(), current.Stage.Close())
		}
	}
	observed := executionplan.InterruptedPostgresLogicalCandidateObservation{
		LaunchRevision: launchRevision, Actor: replacement, ContainerID: launch.GetContainerId(),
		Payload:      backingchange.PostgresStorageIdentity{Device: start.StageDevice, Inode: start.StageInode},
		StagePresent: stage.Stage != nil, State: executionplan.InterruptedPostgresLogicalCandidateState(final.Status),
		StartedAt: final.StartedAt.UTC(), ExitedAt: final.FinishedAt.UTC(), ObservedAt: time.Now().UTC(),
	}
	if err := observed.Validate(request.Attempt, launch, launchRevision, replacement); err != nil {
		return zero, err
	}
	return observed, nil
}

func (executor *Executor) observeInterruptedLogicalRestoreState(ctx context.Context, request RestoreCandidateRequest,
	start LogicalRestoreCandidateStart, stage instancestage.PostgresRestoreRecovery, program []string,
) (toolCompletion, error) {
	var zero toolCompletion
	named, err := executor.findContainer(ctx, logicalRestoreCandidateName(request))
	if err != nil {
		return zero, err
	}
	absent, err := executor.writerAbsent(ctx, start.Launch.ContainerID)
	if err != nil {
		return zero, err
	}
	if absent && named == "" {
		return toolCompletion{Status: string(executionplan.InterruptedPostgresLogicalCandidateAbsent)}, nil
	}
	if absent || named != start.Launch.ContainerID || !stage.VolumePresent || !stage.PayloadPresent {
		return zero, invalidLogicalRestoreCandidate()
	}
	readback, err := executor.observeLogicalRestoreCandidate(ctx, request, start, program)
	if err != nil {
		return zero, err
	}
	state := readback.State
	switch state.Status {
	case "created":
		if !state.Running && !state.OOMKilled && state.ExitCode == 0 {
			return state, nil
		}
	case "running":
		if state.Running && !state.OOMKilled && state.ExitCode == 0 {
			return state, nil
		}
	case "exited":
		if !state.Running {
			return state, nil
		}
	}
	return zero, invalidLogicalRestoreCandidate()
}

func openInterruptedLogicalRestoreCandidate(ctx context.Context, request LogicalRestoreCandidateRequest,
	launch *agentpb.BackingChangeCandidateLaunch, launchRevision int64, replacement workexecution.Identity,
) (RestoreCandidateRequest, LogicalRestoreCandidateStart, error) {
	return openLogicalRestoreCandidateReadback(ctx, request, launch, launchRevision, replacement, false)
}

func openLogicalRestoreCandidateReadback(
	ctx context.Context,
	request LogicalRestoreCandidateRequest,
	launch *agentpb.BackingChangeCandidateLaunch,
	launchRevision int64,
	replacement workexecution.Identity,
	requireRetired bool,
) (RestoreCandidateRequest, LogicalRestoreCandidateStart, error) {
	var private RestoreCandidateRequest
	var start LogicalRestoreCandidateStart
	attempt, plan := request.Attempt, request.Plan
	now := time.Now().UTC()
	deadline, bounded := ctx.Deadline()
	if !bounded || !deadline.After(now) || ctx.Err() != nil ||
		attempt.Validate() != nil || attempt.Direction != workexecution.Forward || attempt.Executor.Executor != workexecution.Agent ||
		attempt.StartedAt == nil || attempt.FinishedAt != nil || !requireRetired && now.Before(attempt.Deadline) ||
		replacement.Validate() != nil || replacement.Executor != workexecution.Agent || replacement.HostID != attempt.Executor.HostID ||
		replacement.Generation <= attempt.Executor.Generation || request.GrantRevision <= 0 || launchRevision <= request.GrantRevision ||
		plan.Operation != backingchange.ReplaceWithDatabase || plan.PriorRuntime == nil || plan.PriorVolume == plan.CandidateVolume ||
		request.Stage.TaskID != attempt.TaskID || request.Stage.AttemptID != attempt.ID || request.Stage.Engine != instancestage.Postgres {
		return private, start, invalidLogicalRestoreCandidate()
	}
	first, err := (backingchange.Cutover{Plan: attempt.Input}).Begin(plan)
	if err != nil || first.Pending == nil || *first.Pending != request.Effect ||
		request.Effect.Step != backingchange.VerifyCandidate {
		return private, start, invalidLogicalRestoreCandidate()
	}
	identity, err := workexecution.EncodeAgentAttempt(attempt)
	if err != nil {
		return private, start, err
	}
	launchRequest := &agentpb.BackingChangeLaunchRequest{
		Attempt:        identity,
		EffectSequence: 1,
		GrantRevision:  request.GrantRevision,
		Action:         &agentpb.BackingChangeLaunchRequest_Record{Record: launch},
	}
	if executionplan.RejectUnknown(launchRequest) != nil ||
		executionplan.ValidateBackingChangeLogicalLaunch(launchRequest, attempt, plan, request.Artifact) != nil {
		return private, start, invalidLogicalRestoreCandidate()
	}
	private, err = openLogicalRestorePrivateStage(request, deadline.Sub(now))
	if err != nil {
		return private, start, err
	}
	logical := launch.GetPostgresLogical()
	start = LogicalRestoreCandidateStart{Effect: request.Effect, AttemptID: attempt.ID, Executor: attempt.Executor,
		GrantRevision: request.GrantRevision, Artifact: *plan.RestoreArtifact, CandidateVolume: plan.CandidateVolume,
		SourceBytes: logical.GetSourceBytes(), SourceSHA256: [sha256.Size]byte(logical.GetSourceSha256()), StageDevice: logical.GetPayloadDevice(),
		StageInode: logical.GetPayloadInode(), Launch: RestoreCandidateLaunch{PointID: plan.RecoveryPoint, ContainerID: launch.GetContainerId(),
			StageVolumeName: logical.GetStageVolumeName()}}
	return private, start, nil
}

func openLogicalRestorePrivateStage(
	request LogicalRestoreCandidateRequest,
	timeout time.Duration,
) (RestoreCandidateRequest, error) {
	runtime, err := openInterruptedLogicalRestoreRuntime(request)
	if err != nil {
		return RestoreCandidateRequest{}, err
	}
	plan := request.Plan
	volumeDir, err := environmentpath.Derive(
		request.Stage.PostgresRestore.VolumeRoot,
		environmentpath.Scope{ProjectKind: environmentpath.ProjectKindBacking,
			ProjectID: plan.BackingProject, EnvironmentID: plan.Environment},
	)
	private := RestoreCandidateRequest{Stage: request.Stage, PointID: plan.RecoveryPoint,
		ImageReference: runtime.GetImageReference(), ImageID: "sha256:" + hex.EncodeToString(runtime.GetLocalImageIdSha256()),
		Timeout: min(timeout, maximumToolTime)}
	if err != nil || volumeDir != request.Stage.PostgresRestore.VolumeDir ||
		volumeDir != runtime.GetCompose().GetAuthorizedVolumeDir() ||
		validateStage(private.Stage, private.Timeout) != nil ||
		!postgres16protocol.ValidDatabaseImage(private.ImageReference) ||
		!strings.Contains(private.ImageReference, "@sha256:") ||
		!workloadimage.LocalIDValid(private.ImageID) {
		return RestoreCandidateRequest{}, invalidLogicalRestoreCandidate()
	}
	return private, nil
}

func openInterruptedLogicalRestoreRuntime(
	request LogicalRestoreCandidateRequest,
) (*agentpb.BackingInstanceRuntime, error) {
	if request.Plan.Mode == backingchange.Managed && request.ManagedEndpoint != nil {
		return executionplan.OpenManagedPostgresPreparation(
			request.Plan,
			*request.ManagedEndpoint,
			request.ManagedEndpointInput,
			request.Attempt.Executor.HostID,
			request.RuntimeInput,
		)
	}
	if request.Plan.Mode != backingchange.Direct || request.ManagedEndpoint != nil ||
		request.ManagedEndpointInput != (workexecution.Input{}) {
		return nil, invalidLogicalRestoreCandidate()
	}
	return executionplan.OpenBackingInstanceRuntime(request.RuntimeInput, request.Plan)
}
