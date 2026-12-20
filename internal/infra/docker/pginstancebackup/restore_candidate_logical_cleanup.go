package pginstancebackup

import (
	"context"
	"errors"
	"time"

	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/docker/instancestage"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

// RetireInterruptedLogicalRestoreCandidate consumes fresh authority for one
// private stop and removal. Reopening that authority only confirms absence.
func (executor *RestoreExecutor) RetireInterruptedLogicalRestoreCandidate(
	ctx context.Context,
	request LogicalRestoreCandidateRequest,
	launch *agentpb.BackingChangeCandidateLaunch,
	grant executionplan.InterruptedPostgresLogicalCleanupGrant,
	actor workexecution.Identity,
	stages *instancestage.Manager,
	verifyBoundary func(context.Context) error,
) (_ executionplan.InterruptedPostgresLogicalCandidateObservation, resultErr error) {
	var zero executionplan.InterruptedPostgresLogicalCandidateObservation
	now := time.Now().UTC()
	if ctx == nil || executor == nil || stages == nil || verifyBoundary == nil || grant.Validate() != nil ||
		now.Before(
			grant.AdmittedAt,
		) || grant.Replay && now.Before(grant.ExpiresAt) || !grant.Replay && !now.Before(grant.ExpiresAt) ||
		grant.Observation.Validate(request.Attempt, launch, grant.Observation.LaunchRevision, actor) != nil {
		return zero, invalidLogicalRestoreCandidate()
	}
	if !grant.Replay {
		var cancel context.CancelFunc
		ctx, cancel = context.WithDeadline(ctx, grant.ExpiresAt)
		defer cancel()
	}
	private, start, err := openInterruptedLogicalRestoreCandidate(
		ctx,
		request,
		launch,
		grant.Observation.LaunchRevision,
		actor,
	)
	if err != nil {
		return zero, err
	}
	stage, err := stages.OpenPostgresRestoreRecovery(ctx, private.Stage, start.StageDevice, start.StageInode)
	if err != nil {
		return zero, err
	}
	stageHeld := stage.Stage != nil
	defer func() {
		if stageHeld {
			resultErr = errors.Join(resultErr, stage.Stage.Close())
		}
	}()
	if stage.Spec != private.Stage || stageHeld && !grant.Observation.StagePresent {
		return zero, invalidLogicalRestoreCandidate()
	}
	logical := request.Artifact.GetPostgresLogicalReplacement()
	program := logicalRestoreProgram(logical.GetDatabaseName(), logical.GetDatabaseRole())
	if err := verifyBoundary(ctx); err != nil {
		return zero, err
	}
	if err := executor.runtime.retireInterruptedLogicalHelper(ctx, private, start, stage, program, grant, verifyBoundary); err != nil {
		return zero, err
	}
	if stageHeld {
		if grant.Replay {
			return zero, invalidLogicalRestoreCandidate()
		}
		if err := verifyBoundary(ctx); err != nil {
			return zero, err
		}
		if err := stages.RemovePostgresRestoreRecovery(ctx, stage); err != nil {
			return zero, err
		}
		stageHeld = false
		if err := stage.Stage.Close(); err != nil {
			return zero, err
		}
	}
	observed, err := executor.ObserveInterruptedLogicalRestoreCandidate(
		ctx,
		request,
		launch,
		grant.Observation.LaunchRevision,
		actor,
		stages,
	)
	if err != nil {
		return zero, err
	}
	if observed.State != executionplan.InterruptedPostgresLogicalCandidateAbsent || observed.StagePresent {
		return zero, invalidLogicalRestoreCandidate()
	}
	if err := verifyBoundary(ctx); err != nil {
		return zero, err
	}
	return observed, nil
}

func (executor *Executor) retireInterruptedLogicalHelper(ctx context.Context, request RestoreCandidateRequest,
	start LogicalRestoreCandidateStart, stage instancestage.PostgresRestoreRecovery, program []string,
	grant executionplan.InterruptedPostgresLogicalCleanupGrant, verifyBoundary func(context.Context) error,
) error {
	state, err := executor.observeInterruptedLogicalRestoreState(ctx, request, start, stage, program)
	if err != nil {
		return err
	}
	if state.Status == string(executionplan.InterruptedPostgresLogicalCandidateAbsent) {
		return nil
	}
	if grant.Replay {
		return invalidLogicalRestoreCandidate()
	}
	before := grant.Observation
	same := state.Status == string(before.State) && state.StartedAt.Equal(before.StartedAt) &&
		state.FinishedAt.Equal(before.ExitedAt)
	exited := before.State == executionplan.InterruptedPostgresLogicalCandidateRunning &&
		state.Status == "exited" && state.StartedAt.Equal(before.StartedAt) && !state.FinishedAt.Before(before.ObservedAt)
	if !same && !exited {
		return invalidLogicalRestoreCandidate()
	}
	container := start.Launch.ContainerID
	if state.Running {
		if err := verifyBoundary(ctx); err != nil {
			return err
		}
		_, stopErr := executor.docker(
			ctx,
			inspectionTime,
			"stop interrupted private logical restore",
			"container",
			"stop",
			"--timeout",
			"8",
			container,
		)
		stopped, err := executor.observeInterruptedLogicalRestoreState(ctx, request, start, stage, program)
		if err != nil || stopped.Status != "exited" || !stopped.StartedAt.Equal(state.StartedAt) {
			return errors.Join(stopErr, err, invalidLogicalRestoreCandidate())
		}
	}
	if err := verifyBoundary(ctx); err != nil {
		return err
	}
	return executor.removeWriter(ctx, container)
}
