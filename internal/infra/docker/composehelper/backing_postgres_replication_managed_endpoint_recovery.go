package composehelper

import (
	"context"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/backingendpoint"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/runner"
	"github.com/AlanD20/groundplane/internal/infra/docker/backingproxy"
)

// ObserveInterruptedPostgresReplicationManagedCandidate reopens the activated
// database and proxy around a Managed route reconciliation. It accepts known
// before, staged, and after configurations without admitting a route change.
func ObserveInterruptedPostgresReplicationManagedCandidate(ctx context.Context, commands runner.Runner,
	input PostgresReplicationServingCreateRecoveryInput, creation executionplan.PostgresReplicationServingCreateGrant,
	start executionplan.PostgresReplicationServingStartGrant, active executionplan.PostgresReplicationServingStarted,
) (executionplan.PostgresReplicationServingStarted, error) {
	var zero executionplan.PostgresReplicationServingStarted
	plan := input.Promotion.Fence.Fence.Probe.Standby.Scope.Plan
	if plan.Validate() != nil || plan.Operation != backingchange.ChangeRuntime || plan.Mode != backingchange.Managed ||
		input.Managed == nil || !start.Replay || active.Validate(start, input.TransferGrant.Shutdown) != nil {
		return zero, invalidReplicationProbe()
	}
	authority := *input.Managed
	selected, err := interruptedPostgresReplicationManagedSelection(plan, input, start, active)
	if err != nil {
		return zero, err
	}
	current, err := recoverInterruptedPostgresReplicationServingCandidate(
		ctx,
		commands,
		input,
		creation,
		start,
		func(ctx context.Context, commands runner.Runner, proxy *backingproxy.Executor, started StartedPostgresRestore) error {
			if !matchesActivatedPostgresReplicationEndpoint(started, active) {
				return invalidReplicationProbe()
			}
			// Inspect verifies the known discovered and saved manifests while
			// retaining a potentially warming active route for the CAS owner.
			_, err := inspectInterruptedPostgresReplicationManagedRoute(ctx, commands, proxy, authority, selected)
			return err
		},
	)
	if err != nil {
		return zero, err
	}
	if current.ObservedAt.Before(active.ObservedAt) ||
		!meetsPostgresReplicationFloor(current.Identity, active.Identity) {
		return zero, invalidReplicationProbe()
	}
	return current, nil
}

func interruptedPostgresReplicationManagedSelection(
	plan backingchange.Plan,
	input PostgresReplicationServingCreateRecoveryInput,
	start executionplan.PostgresReplicationServingStartGrant,
	active executionplan.PostgresReplicationServingStarted,
) (backingproxy.Selection, error) {
	authority := *input.Managed
	reference, err := authority.Reference(plan)
	endpoint := executionplan.StartedBackingPostgresCandidate{
		Prepared: start.Created.Candidate, StartedAt: active.StartedAt,
		Network: active.Network, NetworkID: active.NetworkID, EndpointID: active.EndpointID, Address: active.Address.String(),
	}
	if err != nil || reference != input.ManagedInput ||
		executionplan.ValidateManagedPostgresCandidateNetwork(endpoint, authority) != nil {
		return backingproxy.Selection{}, invalidReplicationProbe()
	}
	return backingproxy.Selection{
		ProjectID: plan.BackingProject, EnvironmentID: plan.Environment, Proxy: backingproxy.Runtime(authority.Proxy),
		Destination: backingproxy.Runtime{
			ContainerID: endpoint.Prepared.ContainerID, ImageID: endpoint.Prepared.LocalImageID, StartedAt: endpoint.StartedAt,
			ServiceID: authority.CandidateServiceID, ComposeName: authority.CandidateComposeName,
			AppliedPlanID: plan.ID, RenderGeneration: authority.CandidateRenderGeneration,
		},
		DestinationEndpointID: endpoint.EndpointID, ConsumerNetwork: backingproxy.Network(authority.ConsumerNetwork),
		ConsumerEndpointID: authority.ConsumerEndpointID, ConsumerIP: authority.ConsumerIP,
		UpstreamNetwork: backingproxy.Network(authority.UpstreamNetwork),
	}, nil
}

func inspectInterruptedPostgresReplicationManagedRoute(
	ctx context.Context,
	commands runner.Runner,
	proxy *backingproxy.Executor,
	authority backingchange.ManagedEndpointAuthority,
	selected backingproxy.Selection,
) (backingendpoint.ManagedObservation, error) {
	if proxy == nil {
		return backingendpoint.ManagedObservation{}, invalidReplicationProbe()
	}
	observed, err := proxy.Inspect(ctx, selected, authority.Transition)
	if err != nil {
		return backingendpoint.ManagedObservation{}, err
	}
	if err := verifyManagedReplicationServingMembers(
		ctx, commands, selected.UpstreamNetwork.DockerID, []string{selected.Proxy.ContainerID, selected.Destination.ContainerID},
	); err != nil {
		return backingendpoint.ManagedObservation{}, err
	}
	return observed, nil
}
