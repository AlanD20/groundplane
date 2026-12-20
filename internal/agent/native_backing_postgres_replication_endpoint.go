package agent

import (
	"context"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/runner"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/docker/composehelper"
)

func (input nativePostgresReplicationCutover) switchManagedPostgresReplicationEndpoint(
	ctx context.Context,
	exchange *nativeExchange,
	commands runner.Runner,
	started, enabled executionplan.PostgresReplicationCutoverReply,
	runtimeInput []byte,
	managed backingchange.ManagedEndpointAuthority,
	managedInput workexecution.Input,
) (backingchange.Cutover, int64, error) {
	var zero backingchange.Cutover
	ctx, cancel, err := input.context(ctx, exchange)
	if err != nil {
		return zero, 0, err
	}
	defer cancel()
	plan := input.standby.Scope.Plan
	if plan.Operation != backingchange.ChangeRuntime || plan.Mode != backingchange.Managed {
		return zero, 0, invalidNativePostgresCutover()
	}
	physical, progress, err := input.openPostgresReplicationEndpoint(
		ctx,
		exchange,
		commands,
		started,
		enabled,
		runtimeInput,
	)
	if err != nil {
		return zero, 0, err
	}
	physical.Managed, physical.ManagedInput = &managed, managedInput
	start, running, receipt := started.ServingStartGrant, started.ServingStarted, *enabled.ServingEnabled
	attempt := input.standby.Scope.Attempt
	verify := func(ctx context.Context) error {
		return composehelper.VerifyPostgresReplicationEndpointCandidate(
			ctx,
			commands,
			physical,
			*start,
			*running,
			receipt,
		)
	}
	if err := verify(ctx); err != nil {
		return zero, 0, err
	}
	target := executionplan.StartedBackingPostgresCandidate{
		Prepared:   start.Created.Candidate,
		StartedAt:  running.StartedAt,
		Network:    running.Network,
		NetworkID:  running.NetworkID,
		EndpointID: running.EndpointID,
		Address:    running.Address.String(),
	}
	bound := executionplan.BoundBackingChange{
		Attempt:              attempt,
		Plan:                 plan,
		Cutover:              progress,
		ManagedEndpoint:      &managed,
		ManagedEndpointInput: managedInput,
	}
	cutover, revision, err := exchange.grantBackingChangeStep(
		ctx,
		bound,
		progress,
		attempt,
		backingchange.SwitchEndpoint,
	)
	if err != nil {
		return zero, 0, err
	}
	bound.Cutover, bound.PendingGrantRevision = cutover, revision
	return exchange.SwitchManagedBackingEndpoint(ctx, commands, bound, attempt, target, verify)
}

func (input nativePostgresReplicationCutover) switchDirectPostgresReplicationEndpoint(
	ctx context.Context,
	exchange *nativeExchange,
	commands runner.Runner,
	started, enabled executionplan.PostgresReplicationCutoverReply,
	runtimeInput []byte,
) (backingchange.Cutover, int64, error) {
	var zero backingchange.Cutover
	ctx, cancel, err := input.context(ctx, exchange)
	if err != nil {
		return zero, 0, err
	}
	defer cancel()
	plan := input.standby.Scope.Plan
	if plan.Operation != backingchange.ChangeRuntime || plan.Mode != backingchange.Direct {
		return zero, 0, invalidNativePostgresCutover()
	}
	physical, progress, err := input.openPostgresReplicationEndpoint(
		ctx,
		exchange,
		commands,
		started,
		enabled,
		runtimeInput,
	)
	if err != nil {
		return zero, 0, err
	}
	attempt := input.standby.Scope.Attempt
	bound := executionplan.BoundBackingChange{Attempt: attempt, Plan: plan, Cutover: progress}
	cutover, revision, err := exchange.grantBackingChangeStep(
		ctx,
		bound,
		progress,
		attempt,
		backingchange.SwitchEndpoint,
	)
	if err != nil {
		return zero, 0, err
	}
	observation, err := composehelper.ObservePostgresReplicationDirectEndpoint(
		ctx, commands, physical, *started.ServingStartGrant, *started.ServingStarted, *enabled.ServingEnabled,
	)
	if err != nil {
		return zero, 0, err
	}
	reply, err := exchange.requestPostgresReplicationCutover(
		ctx,
		attempt,
		executionplan.PostgresReplicationCutoverRequest{
			Action: executionplan.RecordPostgresDirectEndpoint, SwitchRevision: revision, DirectEndpoint: &observation,
		},
	)
	if err != nil {
		// If the report committed but its reply was lost, reopen the exact
		// immutable receipt before returning the original transport error.
		saved, lookupErr := exchange.requestPostgresReplicationCutover(
			ctx,
			attempt,
			executionplan.PostgresReplicationCutoverRequest{
				Action: executionplan.LookupPostgresDirectEndpoint, SwitchRevision: revision,
			},
		)
		if lookupErr != nil || saved.DirectEndpoint == nil || *saved.DirectEndpoint != observation {
			return zero, 0, err
		}
		reply = saved
	}
	receipt := reply.DirectEndpointReceipt
	proof, err := observation.Reference(*cutover.Pending)
	if err != nil || receipt == nil || reply.Revision <= revision || receipt.Effect != *cutover.Pending ||
		receipt.Observed != enabled.ServingEnabled.Observed || receipt.Proof != proof || reply.Evidence != proof {
		return zero, 0, invalidNativePostgresCutover()
	}
	next, err := cutover.Acknowledge(plan, *receipt)
	if err != nil {
		return zero, 0, err
	}
	return next, reply.Revision, nil
}

func (input nativePostgresReplicationCutover) openPostgresReplicationEndpoint(
	ctx context.Context,
	exchange *nativeExchange,
	commands runner.Runner,
	started, enabled executionplan.PostgresReplicationCutoverReply,
	runtimeInput []byte,
) (composehelper.PostgresReplicationServingCreateInput, backingchange.Cutover, error) {
	var zero composehelper.PostgresReplicationServingCreateInput
	start, running := started.ServingStartGrant, started.ServingStarted
	storageGrant, storage := started.ServingCreateStorageGrant, started.ServingCreateStorage
	creation := started.ServingCreateGrant
	if start == nil || running == nil || storageGrant == nil || storage == nil || creation == nil ||
		enabled.ServingEnabled == nil ||
		started.Revision <= start.Revision ||
		enabled.Revision <= started.Revision ||
		commands == nil {
		return zero, backingchange.Cutover{}, invalidNativePostgresCutover()
	}
	plan := input.standby.Scope.Plan
	receipt := *enabled.ServingEnabled
	proof, err := running.Reference(*start, storageGrant.Shutdown)
	if err != nil || proof != receipt.Proof || proof != started.Evidence || proof != enabled.Evidence {
		return zero, backingchange.Cutover{}, invalidNativePostgresCutover()
	}
	progress, err := input.progress.Acknowledge(plan, receipt)
	if err != nil {
		return zero, backingchange.Cutover{}, err
	}
	fence, isolation, err := input.openIsolatedWriter(ctx, exchange, commands)
	if err != nil {
		return zero, backingchange.Cutover{}, err
	}
	private := composehelper.PostgresReplicationPrivatePromotion{Fence: fence, Isolation: *isolation.Observation,
		Intent: storageGrant.ShutdownGrant.Promotion.Intent}
	physical := composehelper.PostgresReplicationServingCreateInput{Private: private, Storage: input.storage,
		TransferGrant: *storageGrant, Transferred: *storage, StorageRevision: creation.StorageRevision,
		RuntimeInput: runtimeInput}
	return physical, progress, nil
}
