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

func (input nativePostgresReplicationCutover) restorePostgresReplicationReplacementRestart(
	ctx context.Context,
	exchange *nativeExchange,
	commands runner.Runner,
	started, enabled, retired executionplan.PostgresReplicationCutoverReply,
	runtimeInput []byte,
	managed *backingchange.ManagedEndpointAuthority,
	managedInput workexecution.Input,
	cutover backingchange.Cutover,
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
		retired.OriginalRetirementGrant == nil || retired.OriginalRetired == nil {
		return zero, invalidNativePostgresCutover()
	}
	originalGrant := *retired.OriginalRetirementGrant
	if _, err := confirmPostgresReplicationOriginalRetired(originalGrant, retired); err != nil ||
		originalGrant.Basis.ServingProof != cutover.Receipts[5].Proof {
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
	if !slices.Equal(cutover.Receipts[:4], beforeSwitch.Receipts) ||
		originalGrant.Basis.Fence != physical.Private.Isolation ||
		originalGrant.Basis.Serving.Candidate.Prepared != started.ServingStartGrant.Created.Candidate {
		return zero, invalidNativePostgresCutover()
	}
	physical.Managed, physical.ManagedInput = managed, managedInput
	bound := executionplan.BoundBackingChange{
		Attempt:              attempt,
		Plan:                 plan,
		ManagedEndpoint:      managed,
		ManagedEndpointInput: managedInput,
	}
	request := executionplan.PostgresReplicationCutoverRequest{Action: executionplan.AdmitPostgresReplacementRestart,
		ServingRevision: originalGrant.Basis.ServingRevision, RetirementRevision: originalGrant.Revision, OriginalRetiredRevision: retired.Revision}
	if observeOnly {
		request.Action = executionplan.LookupPostgresReplacementRestartGrant
	}
	reply, err := exchange.requestPostgresReplicationCutover(ctx, attempt, request)
	if err != nil {
		return zero, err
	}
	grant := reply.ReplacementRestartGrant
	if grant == nil || reply.ReplacementRestartAbsent || grant.Revision != reply.Revision || grant.Validate() != nil ||
		observeOnly &&
			!grant.Replay || grant.OriginalGrant != originalGrant || grant.OriginalRetired != *retired.OriginalRetired ||
		grant.OriginalRetiredRevision != retired.Revision || grant.OriginalRetiredProof != retired.Evidence {
		return zero, invalidNativePostgresCutover()
	}
	request.ReplacementRestartRevision, request.Action = grant.Revision, executionplan.LookupPostgresReplacementRestarted
	if grant.Replay {
		saved, err := exchange.requestPostgresReplicationCutover(ctx, attempt, request)
		if err == nil {
			return confirmPostgresReplicationReplacementRestarted(*grant, saved)
		}
	}
	candidate := originalGrant.Basis.Serving.Candidate
	switch {
	case plan.Mode == backingchange.Managed && managed != nil:
		if err := backupruntime.VerifyManagedPostgresEndpointServing(ctx, commands, bound, candidate); err != nil {
			return zero, err
		}
	case plan.Mode == backingchange.Direct && managed == nil && managedInput == (workexecution.Input{}):
	default:
		return zero, invalidNativePostgresCutover()
	}
	observed, err := composehelper.RestorePostgresReplicationReplacementRestart(ctx, commands, physical,
		*started.ServingStartGrant, *started.ServingStarted, *enabled.ServingEnabled, *grant)
	if err != nil {
		return zero, err
	}
	if managed != nil {
		if err := backupruntime.VerifyManagedPostgresEndpointServing(ctx, commands, bound, observed.Serving.Candidate); err != nil {
			return zero, err
		}
	}
	request.Action, request.ReplacementRestarted = executionplan.RecordPostgresReplacementRestarted, &observed
	reply, err = exchange.requestPostgresReplicationCutover(ctx, attempt, request)
	if err != nil {
		request.Action, request.ReplacementRestarted = executionplan.LookupPostgresReplacementRestarted, nil
		saved, lookupErr := exchange.requestPostgresReplicationCutover(ctx, attempt, request)
		if lookupErr != nil || saved.ReplacementRestarted == nil || *saved.ReplacementRestarted != observed {
			return zero, err
		}
		reply = saved
	}
	return confirmPostgresReplicationReplacementRestarted(*grant, reply)
}

func confirmPostgresReplicationReplacementRestarted(grant executionplan.PostgresReplicationReplacementRestartGrant,
	reply executionplan.PostgresReplicationCutoverReply,
) (executionplan.PostgresReplicationCutoverReply, error) {
	grant.Replay = true
	if reply.ReplacementRestartGrant == nil || *reply.ReplacementRestartGrant != grant ||
		reply.ReplacementRestarted == nil || reply.Revision <= grant.Revision {
		return executionplan.PostgresReplicationCutoverReply{}, invalidNativePostgresCutover()
	}
	proof, err := reply.ReplacementRestarted.Reference(grant)
	if err != nil || proof != reply.Evidence {
		return executionplan.PostgresReplicationCutoverReply{}, invalidNativePostgresCutover()
	}
	return reply, nil
}
