package agent

import (
	"context"
	"time"

	"github.com/AlanD20/groundplane/internal/agent/backupruntime"
	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/docker/composehelpercontainer"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

func (exchange *nativeExchange) runDirectMySQLCutover(ctx context.Context, assignment *agentpb.BackingChangeAssignment,
	bound executionplan.BoundBackingChange, started workexecution.Attempt, volumeRoot string,
	staging *backupruntime.Staging, compose *composehelpercontainer.Executor,
) (backingchange.Receipt, error) {
	var zero backingchange.Receipt
	progress := bound.Cutover
	if ctx == nil || started.StartedAt == nil || !workexecution.SameAssignment(bound.Attempt, started) ||
		bound.Plan.Mode != backingchange.Direct || bound.Runtime.GetMysqlRestoreTool() == nil || progress.Validate(bound.Plan) != nil {
		return zero, invalidDirectMySQLCandidate()
	}
	if len(progress.Receipts) == 6 {
		// Assignment validation reopens the exact acknowledged SQL report.
		// The separate durable completion exchange publishes its result.
		return progress.Receipts[5], nil
	}
	ctx, cancel := context.WithDeadline(ctx, started.Deadline)
	defer cancel()
	final, err := exchange.prepareDirectMySQLFinalData(ctx, assignment, bound, started, volumeRoot, staging, compose)
	if err != nil {
		return zero, err
	}
	enabled, err := exchange.startDirectMySQLCandidate(ctx, assignment, started, final, volumeRoot)
	if err != nil {
		return zero, err
	}
	endpoint, err := exchange.observeDirectMySQLCandidateEndpoint(ctx, assignment, started, final, enabled, volumeRoot)
	if err != nil {
		return zero, err
	}
	return exchange.verifyDirectMySQLServing(ctx, assignment, started, endpoint, volumeRoot)
}

func (exchange *nativeExchange) prepareDirectMySQLFinalData(
	ctx context.Context,
	assignment *agentpb.BackingChangeAssignment,
	bound executionplan.BoundBackingChange,
	started workexecution.Attempt,
	volumeRoot string,
	staging *backupruntime.Staging,
	compose *composehelpercontainer.Executor,
) (verifiedMySQLFinalData, error) {
	var zero verifiedMySQLFinalData
	progress := bound.Cutover
	if len(progress.Receipts) >= 3 {
		return reopenMySQLFinalDataFromAssignment(assignment, progress.Receipts[2])
	}
	if len(progress.Receipts) == 0 {
		if err := verifyDirectMySQLGeneratedFile(ctx, bound.Runtime, volumeRoot); err != nil {
			return zero, err
		}
		effect, err := directMySQLCandidateEffect(bound, started, time.Now())
		if err != nil {
			return zero, err
		}
		dormant, err := exchange.prepareDirectMySQLDormant(ctx, assignment, started, staging, compose, volumeRoot)
		if err != nil {
			return zero, err
		}
		candidate, err := dormant.Generation()
		if err != nil {
			return zero, err
		}
		progress.Pending = &effect
		progress, err = progress.Acknowledge(
			bound.Plan,
			backingchange.Receipt{Effect: effect, Observed: candidate, Proof: candidate.Runtime},
		)
		if err != nil {
			return zero, err
		}
	}
	if len(progress.Receipts) == 1 {
		granted, revision, err := exchange.grantBackingChangeStep(
			ctx,
			bound,
			progress,
			started,
			backingchange.FenceOriginal,
		)
		if err != nil {
			return zero, err
		}
		fence, err := exchange.fenceDirectMySQLOriginal(
			ctx,
			assignment,
			started,
			*granted.Pending,
			revision,
			volumeRoot,
		)
		if err != nil {
			return zero, err
		}
		progress, err = granted.Acknowledge(bound.Plan, fence)
		if err != nil {
			return zero, err
		}
	}
	granted, revision, err := exchange.grantBackingChangeStep(
		ctx,
		bound,
		progress,
		started,
		backingchange.VerifyFinalData,
	)
	if err != nil {
		return zero, err
	}
	final, err := exchange.verifyDirectMySQLFinalData(ctx, assignment, started, *granted.Pending, revision, volumeRoot)
	if err != nil {
		return zero, err
	}
	if _, err := granted.Acknowledge(bound.Plan, final.Receipt); err != nil {
		return zero, err
	}
	return final, nil
}
