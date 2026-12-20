package agent

import (
	"context"
	"slices"

	"github.com/AlanD20/groundplane/internal/agent/backupruntime"
	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/runner"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/docker/composehelper"
)

// retirePostgresReplicationOriginal preserves the exact original for rollback.
// A consumed grant allows observation of the original stop only.
func (input nativePostgresReplicationCutover) retirePostgresReplicationOriginal(
	ctx context.Context,
	exchange *nativeExchange,
	commands runner.Runner,
	started, enabled executionplan.PostgresReplicationCutoverReply,
	runtimeInput []byte,
	managed *backingchange.ManagedEndpointAuthority,
	managedInput workexecution.Input,
	cutover backingchange.Cutover,
	servingRevision int64,
	observeOnly bool,
) (executionplan.PostgresReplicationCutoverReply, error) {
	var zero executionplan.PostgresReplicationCutoverReply
	ctx, cancel, err := input.context(ctx, exchange)
	if err != nil {
		return zero, err
	}
	defer cancel()
	attempt, plan := input.standby.Scope.Attempt, input.standby.Scope.Plan
	if plan.Operation != backingchange.ChangeRuntime || cutover.Validate(plan) != nil || len(cutover.Receipts) != 6 ||
		servingRevision <= enabled.Revision {
		return zero, invalidNativePostgresCutover()
	}
	physical, beforeSwitch, err := input.openPostgresReplicationEndpoint(
		ctx,
		exchange,
		commands,
		started,
		enabled,
		runtimeInput,
	)
	if err != nil {
		return zero, err
	}
	if !slices.Equal(cutover.Receipts[:4], beforeSwitch.Receipts) {
		return zero, invalidNativePostgresCutover()
	}
	physical.Managed, physical.ManagedInput = managed, managedInput
	serving := cutover.Receipts[5]
	request := executionplan.PostgresReplicationCutoverRequest{
		ServingRevision: servingRevision,
		Action:          executionplan.AdmitPostgresOriginalRetirement,
	}
	if observeOnly {
		request.Action = executionplan.LookupPostgresOriginalRetirementGrant
	}
	reply, err := exchange.requestPostgresReplicationCutover(ctx, attempt, request)
	if err != nil {
		return zero, err
	}
	grant := reply.OriginalRetirementGrant
	if grant == nil || reply.OriginalRetirementAbsent || grant.Revision != reply.Revision || grant.Validate() != nil ||
		observeOnly &&
			!grant.Replay || grant.Basis.ServingRevision != servingRevision || grant.Basis.ServingProof != serving.Proof ||
		grant.Basis.Fence != physical.Private.Isolation {
		return zero, invalidNativePostgresCutover()
	}
	generation, err := grant.Basis.Serving.Candidate.Prepared.Generation()
	if err != nil || generation != serving.Observed ||
		grant.Basis.Serving.Candidate.Prepared != started.ServingStartGrant.Created.Candidate ||
		!grant.Basis.Serving.Candidate.StartedAt.Equal(started.ServingStarted.StartedAt) {
		return zero, invalidNativePostgresCutover()
	}
	request.RetirementRevision, request.Action = grant.Revision, executionplan.LookupPostgresOriginalRetired
	if grant.Replay {
		saved, err := exchange.requestPostgresReplicationCutover(ctx, attempt, request)
		if err == nil {
			return confirmPostgresReplicationOriginalRetired(*grant, saved)
		}
	}
	bound := executionplan.BoundBackingChange{
		Attempt:              attempt,
		Plan:                 plan,
		ManagedEndpoint:      managed,
		ManagedEndpointInput: managedInput,
	}
	switch {
	case plan.Mode == backingchange.Managed && managed != nil:
		if err := backupruntime.VerifyManagedPostgresEndpointServing(ctx, commands, bound, grant.Basis.Serving.Candidate); err != nil {
			return zero, err
		}
	case plan.Mode == backingchange.Direct && managed == nil && managedInput == (workexecution.Input{}):
	default:
		return zero, invalidNativePostgresCutover()
	}
	observed, err := composehelper.RetirePostgresReplicationOriginal(ctx, commands, physical,
		*started.ServingStartGrant, *started.ServingStarted, *enabled.ServingEnabled, *grant)
	if err != nil {
		return zero, err
	}
	request.Action, request.OriginalRetired = executionplan.RecordPostgresOriginalRetired, &observed
	reply, err = exchange.requestPostgresReplicationCutover(ctx, attempt, request)
	if err != nil {
		request.Action, request.OriginalRetired = executionplan.LookupPostgresOriginalRetired, nil
		saved, lookupErr := exchange.requestPostgresReplicationCutover(ctx, attempt, request)
		if lookupErr != nil || saved.OriginalRetired == nil || *saved.OriginalRetired != observed {
			return zero, err
		}
		reply = saved
	}
	return confirmPostgresReplicationOriginalRetired(*grant, reply)
}

func confirmPostgresReplicationOriginalRetired(grant executionplan.PostgresReplicationOriginalRetirementGrant,
	reply executionplan.PostgresReplicationCutoverReply,
) (executionplan.PostgresReplicationCutoverReply, error) {
	grant.Replay = true
	if reply.OriginalRetirementGrant == nil || *reply.OriginalRetirementGrant != grant ||
		reply.OriginalRetired == nil || reply.Revision <= grant.Revision {
		return executionplan.PostgresReplicationCutoverReply{}, invalidNativePostgresCutover()
	}
	proof, err := reply.OriginalRetired.Reference(grant)
	if err != nil || proof != reply.Evidence {
		return executionplan.PostgresReplicationCutoverReply{}, invalidNativePostgresCutover()
	}
	return reply, nil
}
