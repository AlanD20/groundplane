package pginstancebackup

import (
	"context"
	"crypto/sha256"
	"errors"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/docker/instancestage"
)

// RetireUnacknowledgedLogicalRestoreCandidate consumes pre-fence cleanup
// authority after the old attempt expires. Only an unbooted, exactly owned
// helper may be removed. The private stage is removed after helper absence.
func (executor *RestoreExecutor) RetireUnacknowledgedLogicalRestoreCandidate(
	ctx context.Context,
	request LogicalRestoreCandidateRequest,
	replacement workexecution.Identity,
	stages *instancestage.Manager,
	verifyBoundary func(context.Context) error,
) error {
	if ctx == nil || executor == nil || stages == nil || verifyBoundary == nil {
		return invalidLogicalRestoreCandidate()
	}
	deadline, bounded := ctx.Deadline()
	now := time.Now().UTC()
	attempt, plan := request.Attempt, request.Plan
	if !bounded || !deadline.After(now) || ctx.Err() != nil || attempt.Validate() != nil ||
		attempt.Direction != workexecution.Forward || attempt.Executor.Executor != workexecution.Agent ||
		attempt.StartedAt == nil || attempt.FinishedAt != nil || now.Before(attempt.Deadline) ||
		replacement.Validate() != nil || replacement.Executor != workexecution.Agent ||
		replacement.HostID != attempt.Executor.HostID || replacement.Generation <= attempt.Executor.Generation ||
		request.GrantRevision <= 0 || plan.Operation != backingchange.ReplaceWithDatabase ||
		plan.PriorRuntime == nil || plan.PriorVolume == plan.CandidateVolume ||
		request.Stage.TaskID != attempt.TaskID || request.Stage.AttemptID != attempt.ID || request.Stage.Engine != instancestage.Postgres {
		return invalidLogicalRestoreCandidate()
	}
	first, err := (backingchange.Cutover{Plan: attempt.Input}).Begin(plan)
	if err != nil || first.Pending == nil || *first.Pending != request.Effect ||
		request.Effect.Step != backingchange.VerifyCandidate ||
		executionplan.ValidateBackupInstanceRestoreArtifactForPlan(plan, request.Artifact) != nil {
		return invalidLogicalRestoreCandidate()
	}
	private, err := openLogicalRestorePrivateStage(request, deadline.Sub(now))
	if err != nil {
		return err
	}
	if err := verifyBoundary(ctx); err != nil {
		return err
	}
	engine := &executor.runtime
	name := logicalRestoreCandidateName(private)
	id, err := engine.findContainer(ctx, name)
	if err != nil {
		return err
	}
	if id != "" {
		logical := request.Artifact.GetPostgresLogicalReplacement()
		program := logicalRestoreProgram(logical.GetDatabaseName(), logical.GetDatabaseRole())
		start := LogicalRestoreCandidateStart{
			Launch: RestoreCandidateLaunch{
				PointID:         private.PointID,
				ContainerID:     id,
				StageVolumeName: private.Stage.VolumeName(),
			},
			SourceSHA256: [sha256.Size]byte(request.Artifact.GetExpectedEvidence().GetSourceSha256()),
		}
		if err := engine.retireUnacknowledgedLogicalHelper(ctx, private, start, stages, program, verifyBoundary); err != nil {
			return err
		}
	}
	if err := engine.requireUnacknowledgedLogicalHelperAbsent(ctx, name, id); err != nil {
		return err
	}
	if err := verifyBoundary(ctx); err != nil {
		return err
	}
	if err := stages.Remove(ctx, private.Stage); err != nil {
		return err
	}
	absent, err := stages.Absent(ctx, private.Stage)
	if err != nil || !absent {
		return errors.Join(err, invalidLogicalRestoreCandidate())
	}
	if err := engine.requireUnacknowledgedLogicalHelperAbsent(ctx, name, id); err != nil {
		return err
	}
	return verifyBoundary(ctx)
}

func (executor *Executor) retireUnacknowledgedLogicalHelper(
	ctx context.Context,
	request RestoreCandidateRequest,
	start LogicalRestoreCandidateStart,
	stages *instancestage.Manager,
	program []string,
	verifyBoundary func(context.Context) error,
) (resultErr error) {
	stage, err := stages.Open(ctx, request.Stage)
	if err != nil {
		return err
	}
	defer func() { resultErr = errors.Join(resultErr, stage.Close()) }()
	if err := verifyBoundary(ctx); err != nil {
		return err
	}
	if err := executor.requireLogicalRestoreUnstarted(ctx, request, start, program); err != nil {
		return err
	}
	return executor.removeWriter(ctx, start.Launch.ContainerID)
}

func (executor *Executor) requireUnacknowledgedLogicalHelperAbsent(ctx context.Context, name, id string) error {
	named, err := executor.findContainer(ctx, name)
	if err != nil || named != "" {
		return errors.Join(err, invalidLogicalRestoreCandidate())
	}
	if id == "" {
		return nil
	}
	absent, err := executor.writerAbsent(ctx, id)
	if err != nil || !absent {
		return errors.Join(err, invalidLogicalRestoreCandidate())
	}
	return nil
}
