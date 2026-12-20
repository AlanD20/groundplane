package composehelper

import (
	"context"
	"time"

	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/runner"
	"github.com/AlanD20/groundplane/internal/infra/docker/backingfence"
)

// ApplyManagedPostgresRollbackShutdownTakeover spends a fresh shutdown
// admission under the replacement lease. The consumed restart exclusion must
// already be visible. A separate observer accounts for the consumed shutdown.
func ApplyManagedPostgresRollbackShutdownTakeover(
	ctx context.Context,
	commands runner.Runner,
	input ManagedPostgresRollbackFenceInput,
	grant ManagedPostgresRollbackFenceGrant,
	scope executionplan.ManagedPostgresRollbackShutdownTakeoverScope,
	authorize ManagedPostgresRollbackOriginalSwitchDispatch,
) error {
	if ctx == nil || commands == nil || authorize == nil || ctx.Err() != nil || !grant.Replay {
		return invalidManagedPostgresRollbackFence()
	}
	now := time.Now()
	if scope.Recovery.AdmittedAt.After(now) || !now.Before(scope.Recovery.ExpiresAt) {
		return invalidManagedPostgresRollbackFence()
	}
	if _, err := openManagedPostgresRollbackFence(input, grant); err != nil {
		return err
	}
	admission := executionplan.ManagedPostgresRollbackFenceAdmission{
		Effect:     grant.Effect,
		Revision:   grant.Revision,
		AdmittedAt: grant.AdmittedAt,
		Replay:     true,
	}
	if err := executionplan.ValidateManagedPostgresRollbackShutdownTakeover(input.Attempt, input.Assignment, admission, scope); err != nil {
		return err
	}
	ctx, cancel := context.WithDeadline(ctx, scope.Recovery.ExpiresAt)
	defer cancel()
	_, err := withManagedPostgresRollbackFence(
		ctx,
		commands,
		input,
		func(engine *backingfence.Executor, read managedPostgresRollbackFenceReads) (ManagedPostgresRollbackFenceReadback, error) {
			effects := managedPostgresRollbackFenceEffects{
				managedPostgresRollbackFenceReads: read,
				fence: func(ctx context.Context, admit backingfence.AdmitRollbackMutation, verify func(context.Context) error) (backingfence.Observation, error) {
					return engine.FencePostgresRollback(ctx, input.Assignment.Current.Primary, admit, verify)
				},
			}
			return ManagedPostgresRollbackFenceReadback{}, applyManagedPostgresRollbackShutdownTakeover(
				ctx,
				input,
				scope,
				authorize,
				effects,
			)
		},
	)
	return err
}

func applyManagedPostgresRollbackShutdownTakeover(
	ctx context.Context,
	input ManagedPostgresRollbackFenceInput,
	scope executionplan.ManagedPostgresRollbackShutdownTakeoverScope,
	authorize ManagedPostgresRollbackOriginalSwitchDispatch,
	effects managedPostgresRollbackFenceEffects,
) error {
	saved := input.Assignment
	prior, err := effects.inspect(ctx)
	if err != nil {
		return err
	}
	if !matchesManagedPostgresRollbackFencePair(saved, prior) ||
		prior.Candidate.Status != backingfence.Running || !prior.Candidate.RestartDisabled {
		return invalidManagedPostgresRollbackFence()
	}
	verify := func(ctx context.Context) error {
		before, err := effects.inspect(ctx)
		if err != nil {
			return err
		}
		if before != prior || !time.Now().Before(scope.Recovery.ExpiresAt) {
			return invalidManagedPostgresRollbackFence()
		}
		route, err := effects.route(ctx, true)
		if err != nil {
			return err
		}
		after, err := effects.inspect(ctx)
		if err != nil {
			return err
		}
		if !route.Converged(saved.Current.Route.Generation) || after != prior ||
			!time.Now().Before(scope.Recovery.ExpiresAt) {
			return invalidManagedPostgresRollbackFence()
		}
		return ctx.Err()
	}
	admitted := false
	_, err = effects.fence(
		ctx,
		func(ctx context.Context, action backingfence.Action, target backingfence.Target) (bool, error) {
			if target != saved.Current.Primary || admitted {
				return false, invalidManagedPostgresRollbackFence()
			}
			switch action {
			case backingfence.DisableRestart:
				return false, nil
			case backingfence.RequestShutdown:
				revision, fresh, err := authorize(ctx)
				if err != nil {
					return false, err
				}
				if !fresh || revision <= scope.Recovery.Revision ||
					ctx.Err() != nil || !time.Now().Before(scope.Recovery.ExpiresAt) {
					return false, invalidManagedPostgresRollbackFence()
				}
				admitted = true
				return true, nil
			default:
				return false, invalidManagedPostgresRollbackFence()
			}
		},
		verify,
	)
	if err == nil && !admitted {
		return invalidManagedPostgresRollbackFence()
	}
	return err
}
