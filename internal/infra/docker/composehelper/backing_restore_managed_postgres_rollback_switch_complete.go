package composehelper

import (
	"context"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingendpoint"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/runner"
	"github.com/AlanD20/groundplane/internal/infra/docker/backingproxy"
)

// CompleteManagedPostgresRollbackOriginalSwitch converges an already dispatched
// reverse switch. The caller must hold the local work claim and authenticate a
// Controller recovery lease that permits convergence. A readback-only lease
// must use ObserveManagedPostgresRollbackOriginalSwitch.
func CompleteManagedPostgresRollbackOriginalSwitch(
	ctx context.Context,
	commands runner.Runner,
	input ManagedPostgresRollbackFenceInput,
	grant ManagedPostgresRollbackOriginalSwitchGrant,
	recovery executionplan.ManagedPostgresRollbackServingRecovery,
) (executionplan.ManagedPostgresRollbackSwitchObservation, error) {
	return withManagedPostgresRollbackSwitchRecovery(
		ctx,
		commands,
		input,
		grant,
		recovery,
		func(ctx context.Context, runtime managedPostgresRollbackSwitchRuntime) (executionplan.ManagedPostgresRollbackSwitchObservation, error) {
			effects := managedPostgresRollbackOriginalSwitchEffects{
				managedPostgresRollbackOriginalSwitchReads: runtime.read,
				switchRoute: runtime.switchRoute,
			}
			return completeManagedPostgresRollbackSwitchRecovery(ctx, input, grant, recovery, effects)
		},
	)
}

func completeManagedPostgresRollbackSwitchRecovery(ctx context.Context, input ManagedPostgresRollbackFenceInput,
	grant ManagedPostgresRollbackOriginalSwitchGrant, recovery executionplan.ManagedPostgresRollbackServingRecovery,
	effects managedPostgresRollbackOriginalSwitchEffects,
) (executionplan.ManagedPostgresRollbackSwitchObservation, error) {
	read := effects.managedPostgresRollbackOriginalSwitchReads
	transition := input.Assignment.Authority.Reverse
	return readManagedPostgresRollbackSwitchRecovery(ctx, input, grant, recovery, read,
		func(ctx context.Context, primary ServingPostgresRestore) (backingproxy.Receipt, error) {
			seen, err := read.route(ctx)
			if err != nil {
				return backingproxy.Receipt{}, err
			}
			if seen.Converged(transition.After.Generation) {
				return read.reconcile(ctx)
			}
			if !managedPostgresRollbackSwitchKnownGenerations(seen, transition) || ctx.Err() != nil ||
				!time.Now().Before(recovery.ExpiresAt) {
				return backingproxy.Receipt{}, invalidManagedPostgresRollbackOriginalSwitch()
			}
			// Switch reattests the sealed proxy and destination after the callback.
			// Its in-proxy lock accepts only this transition's exact file contents.
			return effects.switchRoute(ctx, func(ctx context.Context) error {
				current, err := read.writable(ctx)
				if err != nil {
					return err
				}
				if current.Started != primary.Started || current.PostmasterStartedAt != primary.PostmasterStartedAt ||
					current.ServerVersion != primary.ServerVersion || !time.Now().Before(recovery.ExpiresAt) {
					return invalidManagedPostgresRollbackOriginalSwitch()
				}
				return ctx.Err()
			})
		})
}

func managedPostgresRollbackSwitchKnownGenerations(
	seen backingendpoint.ManagedObservation,
	transition backingendpoint.ManagedTransition,
) bool {
	before, after := transition.Before.Generation, transition.After.Generation
	return (seen.ActiveGeneration == before || seen.ActiveGeneration == after) &&
		(seen.SavedGeneration == before || seen.SavedGeneration == after) &&
		(seen.RestartGeneration == before || seen.RestartGeneration == after)
}
