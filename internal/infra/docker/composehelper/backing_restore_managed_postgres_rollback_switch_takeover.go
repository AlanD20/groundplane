package composehelper

import (
	"context"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingendpoint"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/runner"
)

// ApplyManagedPostgresRollbackSwitchTakeover changes the stable proxy's
// upstream once under a replacement lease and fresh dispatch. The caller
// authenticates the lease and holds the local Work claim. Settlement requires
// independent readback under a separate grant.
func ApplyManagedPostgresRollbackSwitchTakeover(
	ctx context.Context,
	commands runner.Runner,
	input ManagedPostgresRollbackFenceInput,
	artifact []byte,
	anchorRevision int64,
	anchorAt time.Time,
	recovery executionplan.ManagedPostgresRollbackServingRecovery,
	authorize ManagedPostgresRollbackOriginalSwitchDispatch,
) error {
	if ctx == nil || commands == nil || authorize == nil || ctx.Err() != nil {
		return invalidManagedPostgresRollbackOriginalSwitch()
	}
	now := time.Now()
	if recovery.AdmittedAt.After(now) || !now.Before(recovery.ExpiresAt) {
		return invalidManagedPostgresRollbackOriginalSwitch()
	}
	scope := executionplan.ManagedPostgresRollbackSwitchTakeoverScope{
		Recovery:       recovery,
		AnchorRevision: anchorRevision,
		AnchorAt:       anchorAt,
	}
	effect, err := executionplan.ManagedPostgresRollbackSwitchEffect(input.Assignment)
	if err != nil {
		return err
	}
	if err := executionplan.ValidateManagedPostgresRollbackSwitchTakeover(input.Attempt, input.Assignment, effect, scope); err != nil {
		return err
	}
	spec, err := openManagedPostgresRollbackSwitchArtifact(input, artifact)
	if err != nil {
		return err
	}
	ctx, cancel := context.WithDeadline(ctx, recovery.ExpiresAt)
	defer cancel()
	_, err = withManagedPostgresRollbackOriginalSwitch(
		ctx,
		commands,
		input,
		spec,
		func(runtime managedPostgresRollbackSwitchRuntime) (ManagedPostgresRollbackOriginalSwitchReadback, error) {
			saved := input.Assignment
			effects := managedPostgresRollbackOriginalSwitchEffects{
				managedPostgresRollbackOriginalSwitchReads: runtime.read,
				switchRoute: runtime.switchRoute,
			}
			return ManagedPostgresRollbackOriginalSwitchReadback{}, applyManagedPostgresRollbackSwitchTakeover(
				ctx,
				saved.Started.Route,
				saved.Authority.Reverse.Before.Generation,
				recovery.Revision,
				authorize,
				effects,
			)
		},
	)
	return err
}

func applyManagedPostgresRollbackSwitchTakeover(
	ctx context.Context,
	expected backingendpoint.ManagedObservation,
	generation uint64,
	leaseRevision int64,
	authorize ManagedPostgresRollbackOriginalSwitchDispatch,
	effects managedPostgresRollbackOriginalSwitchEffects,
) error {
	verifyRoute := func(ctx context.Context) error {
		route, err := effects.route(ctx)
		if err != nil {
			return err
		}
		if route != expected || !route.Converged(generation) {
			return invalidManagedPostgresRollbackOriginalSwitch()
		}
		return ctx.Err()
	}
	if _, err := effects.writable(ctx); err != nil {
		return err
	}
	if err := verifyRoute(ctx); err != nil {
		return err
	}
	if err := effects.checkReplicationCleanup(ctx, true); err != nil {
		return err
	}
	var admitted bool
	_, err := effects.switchRoute(ctx, func(ctx context.Context) error {
		if admitted || ctx.Err() != nil {
			return invalidManagedPostgresRollbackOriginalSwitch()
		}
		if err := verifyRoute(ctx); err != nil {
			return err
		}
		if err := effects.physical(ctx); err != nil {
			return err
		}
		revision, fresh, err := authorize(ctx)
		if err != nil {
			return err
		}
		if !fresh || revision <= leaseRevision || ctx.Err() != nil {
			return invalidManagedPostgresRollbackOriginalSwitch()
		}
		admitted = true
		if err := verifyRoute(ctx); err != nil {
			return err
		}
		if err := effects.physical(ctx); err != nil {
			return err
		}
		return ctx.Err()
	})
	if err != nil {
		return err
	}
	if !admitted || ctx.Err() != nil {
		return invalidManagedPostgresRollbackOriginalSwitch()
	}
	return nil
}
