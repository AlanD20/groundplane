package agent

import (
	"context"
	"net/netip"
	"slices"
	"time"

	"github.com/AlanD20/groundplane/internal/agent/backupruntime"
	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/postgrescandidateaccess"
	"github.com/AlanD20/groundplane/internal/common/runner"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/docker/composehelper"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

func (input nativePostgresReplicationCutover) verifyPostgresReplicationServing(
	ctx context.Context,
	exchange *nativeExchange,
	commands runner.Runner,
	started, enabled executionplan.PostgresReplicationCutoverReply,
	runtimeInput []byte,
	managed *backingchange.ManagedEndpointAuthority,
	managedInput workexecution.Input,
	cutover backingchange.Cutover,
	endpoint backingchange.Receipt,
	switchRevision, savedServingRevision int64,
) (backingchange.Receipt, int64, error) {
	var zero backingchange.Receipt
	ctx, cancel, err := input.context(ctx, exchange)
	if err != nil {
		return zero, 0, err
	}
	defer cancel()
	attempt, plan := input.standby.Scope.Attempt, input.standby.Scope.Plan
	if plan.Operation != backingchange.ChangeRuntime || cutover.Validate(plan) != nil || len(cutover.Receipts) < 5 ||
		cutover.Receipts[4] != endpoint || endpoint.Effect.Step != backingchange.SwitchEndpoint || switchRevision <= enabled.Revision {
		return zero, 0, invalidNativePostgresServing()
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
		return zero, 0, err
	}
	if !slices.Equal(cutover.Receipts[:4], beforeSwitch.Receipts) {
		return zero, 0, invalidNativePostgresServing()
	}
	bound := executionplan.BoundBackingChange{
		Attempt:              attempt,
		Plan:                 plan,
		ManagedEndpoint:      managed,
		ManagedEndpointInput: managedInput,
	}
	candidate := executionplan.StartedBackingPostgresCandidate{Prepared: started.ServingStartGrant.Created.Candidate,
		StartedAt: started.ServingStarted.StartedAt, Network: started.ServingStarted.Network, NetworkID: started.ServingStarted.NetworkID,
		EndpointID: started.ServingStarted.EndpointID, Address: started.ServingStarted.Address.String()}
	var listener netip.Addr
	switch plan.Mode {
	case backingchange.Direct:
		if managed != nil || managedInput != (workexecution.Input{}) {
			return zero, 0, invalidNativePostgresServing()
		}
	case backingchange.Managed:
		if managed == nil {
			return zero, 0, invalidNativePostgresServing()
		}
		reference, err := managed.Reference(plan)
		if err != nil || reference != managedInput || managed.HostID != attempt.Executor.HostID ||
			executionplan.ValidateManagedPostgresCandidateNetwork(candidate, *managed) != nil {
			return zero, 0, invalidNativePostgresServing()
		}
		physical.Managed, physical.ManagedInput = managed, managedInput
		listener = managed.ConsumerIP
	default:
		return zero, 0, invalidNativePostgresServing()
	}
	if len(cutover.Receipts) == 6 {
		if savedServingRevision <= switchRevision {
			return zero, 0, invalidNativePostgresServing()
		}
		return cutover.Receipts[5], savedServingRevision, nil
	}
	cutover, grantRevision, err := exchange.grantBackingChangeStep(
		ctx,
		bound,
		cutover,
		attempt,
		backingchange.VerifyServing,
	)
	if err != nil {
		return zero, 0, err
	}
	if grantRevision <= switchRevision {
		return zero, 0, invalidNativePostgresServing()
	}
	effect := *cutover.Pending
	observe := func(ctx context.Context) (executionplan.PostgresServingObservation, error) {
		var zero executionplan.PostgresServingObservation
		if managed != nil {
			if err := backupruntime.VerifyManagedPostgresEndpointServing(ctx, commands, bound, candidate); err != nil {
				return zero, err
			}
		}
		observed, err := composehelper.ObservePostgresReplicationServingHealth(
			ctx, commands, physical, *started.ServingStartGrant, *started.ServingStarted, *enabled.ServingEnabled,
		)
		if err != nil {
			return zero, err
		}
		if observed.Candidate != candidate {
			return zero, invalidNativePostgresServing()
		}
		if managed != nil {
			if err := composehelper.ProbeManagedPostgresReplicationListener(ctx, commands, plan, *managed, managedInput, candidate); err != nil {
				return zero, err
			}
			if err := backupruntime.VerifyManagedPostgresEndpointServing(ctx, commands, bound, candidate); err != nil {
				return zero, err
			}
			observed.ObservedAt = time.Now().UTC()
		}
		return observed, nil
	}
	observed, err := observe(ctx)
	if err != nil {
		return zero, 0, err
	}
	wire, err := encodeNativePostgresServingReport(ctx, attempt, effect, grantRevision, endpoint, observed)
	if err != nil {
		return zero, 0, err
	}
	scope := &agentpb.BackingChangePostgresServingAccessScope{Observed: wire,
		EndpointProof: postgrescandidateaccess.EncodeServingReference(endpoint.Proof)}
	if _, err := exchange.verifyPostgresServingAccess(ctx, scope, plan.Consumers, observe, listener); err != nil {
		return zero, 0, err
	}
	final, err := observe(ctx)
	if err != nil {
		return zero, 0, err
	}
	if final.Candidate != observed.Candidate || final.ServerVersion != observed.ServerVersion ||
		!final.PostmasterStartedAt.Equal(observed.PostmasterStartedAt) {
		return zero, 0, invalidNativePostgresServing()
	}
	proof, receiptRevision, err := exchange.ReportBackingChangePostgresServing(
		ctx,
		attempt,
		effect,
		grantRevision,
		endpoint,
		final,
	)
	if err != nil {
		return zero, 0, err
	}
	if receiptRevision <= grantRevision || proof.Validate() != nil {
		return zero, 0, invalidNativePostgresServing()
	}
	return backingchange.Receipt{
		Effect:                effect,
		Observed:              effect.Target,
		Proof:                 proof,
		ObservedEndpointEpoch: effect.EndpointEpoch,
	}, receiptRevision, nil
}
