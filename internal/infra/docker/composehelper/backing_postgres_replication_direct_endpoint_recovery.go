package composehelper

import (
	"context"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/backingendpoint"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/runner"
	"github.com/AlanD20/groundplane/internal/infra/docker/backingproxy"
)

// ObserveInterruptedPostgresReplicationDirectEndpoint confirms that the
// activated candidate exclusively owns the stable alias on the reviewed network.
// The historical Start grant retains readback authority only.
func ObserveInterruptedPostgresReplicationDirectEndpoint(ctx context.Context, commands runner.Runner,
	input PostgresReplicationServingCreateRecoveryInput, creation executionplan.PostgresReplicationServingCreateGrant,
	start executionplan.PostgresReplicationServingStartGrant, active executionplan.PostgresReplicationServingStarted,
) (executionplan.PostgresReplicationDirectEndpointObservation, error) {
	var zero executionplan.PostgresReplicationDirectEndpointObservation
	fence := input.Promotion.Fence.Fence
	plan := fence.Probe.Standby.Scope.Plan
	if plan.Validate() != nil || plan.Operation != backingchange.ChangeRuntime || plan.Mode != backingchange.Direct ||
		input.Managed != nil || !start.Replay || active.Validate(start, input.TransferGrant.Shutdown) != nil {
		return zero, invalidReplicationProbe()
	}
	alias := backingendpoint.New(plan.Service)
	observed, err := recoverInterruptedPostgresReplicationServingCandidate(
		ctx,
		commands,
		input,
		creation,
		start,
		func(ctx context.Context, commands runner.Runner, _ *backingproxy.Executor, started StartedPostgresRestore) error {
			if !matchesActivatedPostgresReplicationEndpoint(started, active) {
				return invalidReplicationProbe()
			}
			return verifyDirectReplicationAlias(
				ctx,
				commands,
				alias,
				active,
				start.Created.Candidate.ContainerID,
				fence.Intent.Original.Target.ContainerID,
			)
		},
	)
	if err != nil {
		return zero, err
	}
	result := executionplan.PostgresReplicationDirectEndpointObservation{StableAlias: alias, Serving: observed}
	if err := result.Validate(plan, active); err != nil {
		return zero, err
	}
	return result, nil
}

func matchesActivatedPostgresReplicationEndpoint(
	started StartedPostgresRestore,
	active executionplan.PostgresReplicationServingStarted,
) bool {
	return started.StartedAt.Equal(active.StartedAt) && started.Network == active.Network &&
		started.NetworkID == active.NetworkID && started.EndpointID == active.EndpointID &&
		started.Address == active.Address.String()
}
