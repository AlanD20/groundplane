package composehelper

import (
	"context"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/backingendpoint"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/runner"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/docker/backingproxy"
)

// ObserveInterruptedPostgresReplicationServingHealth verifies the active
// PostgreSQL boot after SwitchEndpoint. Only the exact published route is
// accepted. The historical Start grant retains readback authority only.
func ObserveInterruptedPostgresReplicationServingHealth(ctx context.Context, commands runner.Runner,
	input PostgresReplicationServingCreateRecoveryInput, creation executionplan.PostgresReplicationServingCreateGrant,
	start executionplan.PostgresReplicationServingStartGrant, active executionplan.PostgresReplicationServingStarted,
) (executionplan.PostgresServingObservation, error) {
	var zero executionplan.PostgresServingObservation
	fence := input.Promotion.Fence.Fence
	plan := fence.Probe.Standby.Scope.Plan
	if plan.Validate() != nil || plan.Operation != backingchange.ChangeRuntime ||
		!start.Replay || active.Validate(start, input.TransferGrant.Shutdown) != nil {
		return zero, invalidReplicationProbe()
	}
	var selected backingproxy.Selection
	switch plan.Mode {
	case backingchange.Direct:
		if input.Managed != nil || input.ManagedInput != (workexecution.Input{}) {
			return zero, invalidReplicationProbe()
		}
	case backingchange.Managed:
		if input.Managed == nil {
			return zero, invalidReplicationProbe()
		}
		var err error
		selected, err = interruptedPostgresReplicationManagedSelection(plan, input, start, active)
		if err != nil {
			return zero, err
		}
	default:
		return zero, invalidReplicationProbe()
	}
	var health executionplan.PostgresServingObservation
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
			checkEndpoint := func() error {
				if input.Managed != nil {
					authority := *input.Managed
					route, err := inspectInterruptedPostgresReplicationManagedRoute(
						ctx,
						commands,
						proxy,
						authority,
						selected,
					)
					if err != nil {
						return err
					}
					if !route.Converged(authority.Transition.After.Generation) {
						return invalidReplicationProbe()
					}
					return nil
				}
				return verifyDirectReplicationAlias(ctx, commands, backingendpoint.New(plan.Service), active,
					started.Prepared.ContainerID, fence.Intent.Original.Target.ContainerID)
			}
			if err := checkEndpoint(); err != nil {
				return err
			}
			probe, err := probeServingPostgresRestore(ctx, commands, started)
			if err != nil {
				return err
			}
			if input.Managed != nil {
				if err := ProbeManagedPostgresReplicationListener(ctx, commands, plan, *input.Managed, input.ManagedInput, started); err != nil {
					return err
				}
			}
			if err := checkEndpoint(); err != nil {
				return err
			}
			health = executionplan.PostgresServingObservation{
				Candidate: started, ServerVersion: probe.ServerVersion, PostmasterStartedAt: probe.PostmasterStartedAt,
			}
			return nil
		},
	)
	if err != nil {
		return zero, err
	}
	if current.ObservedAt.Before(active.ObservedAt) ||
		!meetsPostgresReplicationFloor(current.Identity, active.Identity) {
		return zero, invalidReplicationProbe()
	}
	health.ObservedAt = current.ObservedAt
	if err := health.Validate(); err != nil {
		return zero, err
	}
	return health, nil
}
