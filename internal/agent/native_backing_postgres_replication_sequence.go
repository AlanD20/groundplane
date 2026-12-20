package agent

import (
	"context"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/runner"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
)

// finishFreshPostgresReplicationChange starts at an acknowledged private
// standby. An interrupted attempt requires reconciliation of the durable
// grants before it can enter any mutating phase again.
func (input nativePostgresReplicationCutover) finishFreshPostgresReplicationChange(
	ctx context.Context,
	exchange *nativeExchange,
	commands runner.Runner,
	runtimeInput []byte,
	managed *backingchange.ManagedEndpointAuthority,
	managedInput workexecution.Input,
	prepareConfiguration func(context.Context) error,
) (workexecution.Attempt, error) {
	var zero workexecution.Attempt
	attempt, plan := input.standby.Scope.Attempt, input.standby.Scope.Plan
	if commands == nil || input.confirmClaim == nil || plan.Operation != backingchange.ChangeRuntime ||
		input.fenceRevision != 0 || len(input.progress.Receipts) != 1 || input.progress.Pending != nil ||
		input.progress.Validate(plan) != nil || len(runtimeInput) == 0 {
		return zero, invalidNativePostgresCutover()
	}
	if plan.Mode == backingchange.Managed {
		if managed == nil || prepareConfiguration == nil {
			return zero, invalidNativePostgresCutover()
		}
		ref, err := managed.Reference(plan)
		if err != nil || ref != managedInput || managed.HostID != attempt.Executor.HostID {
			return zero, invalidNativePostgresCutover()
		}
	} else if plan.Mode != backingchange.Direct || managed != nil || managedInput != (workexecution.Input{}) {
		return zero, invalidNativePostgresCutover()
	}
	effectCtx, cancel, err := input.context(ctx, exchange)
	if err != nil {
		return zero, err
	}
	defer cancel()
	input, enableRevision, err := input.prepareFreshPostgresReplacement(
		effectCtx,
		exchange,
		commands,
		prepareConfiguration,
	)
	if err != nil {
		return zero, err
	}
	started, err := input.promoteFreshPostgresReplacement(
		effectCtx,
		exchange,
		commands,
		runtimeInput,
		managed,
		managedInput,
		enableRevision,
	)
	if err != nil {
		return zero, err
	}
	enabled, err := input.commitServingEnable(effectCtx, exchange, started)
	if err != nil {
		return zero, err
	}
	var switched backingchange.Cutover
	var switchRevision int64
	if managed == nil {
		switched, switchRevision, err = input.switchDirectPostgresReplicationEndpoint(
			effectCtx,
			exchange,
			commands,
			started,
			enabled,
			runtimeInput,
		)
	} else {
		switched, switchRevision, err = input.switchManagedPostgresReplicationEndpoint(effectCtx, exchange, commands, started, enabled, runtimeInput, *managed, managedInput)
	}
	if err != nil {
		return zero, err
	}
	if len(switched.Receipts) != 5 || switched.Pending != nil {
		return zero, invalidNativePostgresCutover()
	}
	serving, servingRevision, err := input.verifyPostgresReplicationServing(
		effectCtx,
		exchange,
		commands,
		started,
		enabled,
		runtimeInput,
		managed,
		managedInput,
		switched,
		switched.Receipts[4],
		switchRevision,
		0,
	)
	if err != nil {
		return zero, err
	}
	pendingServing, err := switched.Begin(plan)
	if err != nil {
		return zero, err
	}
	verified, err := pendingServing.Acknowledge(plan, serving)
	if err != nil {
		return zero, err
	}
	retired, err := input.retirePostgresReplicationOriginal(
		effectCtx,
		exchange,
		commands,
		started,
		enabled,
		runtimeInput,
		managed,
		managedInput,
		verified,
		servingRevision,
		false,
	)
	if err != nil {
		return zero, err
	}
	restarted, err := input.restorePostgresReplicationReplacementRestart(
		effectCtx,
		exchange,
		commands,
		started,
		enabled,
		retired,
		runtimeInput,
		managed,
		managedInput,
		verified,
		false,
	)
	if err != nil {
		return zero, err
	}
	return exchange.publishBackingChangeCompletion(ctx, attempt, restarted.Evidence)
}

func (input nativePostgresReplicationCutover) prepareFreshPostgresReplacement(
	ctx context.Context,
	exchange *nativeExchange,
	commands runner.Runner,
	prepareConfiguration func(context.Context) error,
) (nativePostgresReplicationCutover, int64, error) {
	var zero nativePostgresReplicationCutover
	attempt, plan := input.standby.Scope.Attempt, input.standby.Scope.Plan
	var err error
	input.progress, input.fenceRevision, err = exchange.grantFreshPostgresReplicationStep(
		ctx,
		attempt,
		plan,
		input.progress,
		backingchange.FenceOriginal,
	)
	if err != nil {
		return zero, 0, err
	}
	// Abandoned private preparation must leave no serving file behind. Once
	// the verified standby enters cutover, prepare its file before disconnect.
	if plan.Mode == backingchange.Managed {
		if err := prepareConfiguration(ctx); err != nil {
			return zero, 0, err
		}
	}
	isolated, err := input.isolateWriter(ctx, exchange, commands, false)
	if err != nil {
		return zero, 0, err
	}
	drained, err := input.drainWriter(ctx, exchange, commands, false)
	if err != nil {
		return zero, 0, err
	}
	cutoff, err := input.captureCutoff(ctx, exchange, commands)
	if err != nil {
		return zero, 0, err
	}
	if drained.Revision <= isolated.Revision || cutoff.Revision <= drained.Revision || cutoff.Cutoff == nil ||
		cutoff.Cutoff.PriorRevision != drained.Revision || cutoff.Cutoff.PriorEvidence != drained.Evidence {
		return zero, 0, invalidNativePostgresCutover()
	}
	fence := *input.progress.Pending
	input.progress, err = input.progress.Acknowledge(plan, backingchange.Receipt{
		Effect: fence, Observed: fence.Target, Proof: isolated.Evidence, FinalCommit: cutoff.Evidence,
	})
	if err != nil {
		return zero, 0, err
	}
	var replayRevision int64
	input.progress, replayRevision, err = exchange.grantFreshPostgresReplicationStep(
		ctx,
		attempt,
		plan,
		input.progress,
		backingchange.VerifyFinalData,
	)
	if err != nil {
		return zero, 0, err
	}
	replayed, err := input.verifyReplay(ctx, exchange, commands, replayRevision)
	if err != nil {
		return zero, 0, err
	}
	if replayRevision <= cutoff.Revision || replayed.Revision <= replayRevision {
		return zero, 0, invalidNativePostgresCutover()
	}
	replay := *input.progress.Pending
	input.progress, err = input.progress.Acknowledge(plan, backingchange.Receipt{
		Effect: replay, Observed: replay.Target, Proof: replayed.Evidence,
	})
	if err != nil {
		return zero, 0, err
	}
	var enableRevision int64
	input.progress, enableRevision, err = exchange.grantFreshPostgresReplicationStep(
		ctx,
		attempt,
		plan,
		input.progress,
		backingchange.EnableCandidate,
	)
	if err != nil {
		return zero, 0, err
	}
	if enableRevision <= replayed.Revision {
		return zero, 0, invalidNativePostgresCutover()
	}
	return input, enableRevision, nil
}

func (exchange *nativeExchange) grantFreshPostgresReplicationStep(ctx context.Context, attempt workexecution.Attempt,
	plan backingchange.Plan, progress backingchange.Cutover, step backingchange.Step,
) (backingchange.Cutover, int64, error) {
	pending, err := progress.Begin(plan)
	if err != nil {
		return backingchange.Cutover{}, 0, err
	}
	if pending.Pending.Step != step {
		return backingchange.Cutover{}, 0, invalidNativePostgresCutover()
	}
	revision, replay, err := exchange.BackingChangeGrant(ctx, attempt, *pending.Pending)
	if err != nil {
		return backingchange.Cutover{}, 0, err
	}
	if replay {
		return backingchange.Cutover{}, 0, invalidNativePostgresCutover()
	}
	return pending, revision, nil
}

func (input nativePostgresReplicationCutover) promoteFreshPostgresReplacement(
	ctx context.Context,
	exchange *nativeExchange,
	commands runner.Runner,
	runtimeInput []byte,
	managed *backingchange.ManagedEndpointAuthority,
	managedInput workexecution.Input,
	enableRevision int64,
) (executionplan.PostgresReplicationCutoverReply, error) {
	var zero executionplan.PostgresReplicationCutoverReply
	promoted, err := input.promotePrivateStandby(ctx, exchange, commands, enableRevision, false)
	if err != nil {
		return zero, err
	}
	shutdown, err := input.shutdownPrivateStandby(ctx, exchange, commands, enableRevision, promoted, false)
	if err != nil {
		return zero, err
	}
	transferred, err := input.transferPrivateStandbyStorage(ctx, exchange, commands, shutdown, false)
	if err != nil {
		return zero, err
	}
	created, err := input.createDormantServingCandidate(
		ctx,
		exchange,
		commands,
		transferred,
		runtimeInput,
		managed,
		managedInput,
		false,
	)
	if err != nil {
		return zero, err
	}
	return input.startServingCandidate(ctx, exchange, commands, created, runtimeInput, managed, managedInput, false)
}
