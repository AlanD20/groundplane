package backupruntime

import (
	"context"
	"encoding/hex"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/runner"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/docker/backingfence"
)

type AdmitInterruptedManagedPostgresFenceShutdown func(context.Context, time.Time) (bool, executionplan.InterruptedManagedPostgresFenceScope, error)

// ContinueInterruptedManagedPostgresFenceShutdown may stop the exact primary
// once. Restart exclusion must already be visible before the Controller can
// admit shutdown. A replay returns without a Docker mutation.
func ContinueInterruptedManagedPostgresFenceShutdown(
	ctx context.Context,
	commands runner.Runner,
	scope executionplan.InterruptedManagedPostgresFenceScope,
	bound executionplan.BoundBackingChange,
	runtimeInput []byte,
	volumeRoot string,
	admit AdmitInterruptedManagedPostgresFenceShutdown,
) error {
	if ctx == nil || commands == nil || admit == nil || ctx.Err() != nil ||
		scope.ShutdownRevision != 0 || !validInterruptedManagedPostgresFence(scope, bound) {
		return invalidPostgresInstanceFence()
	}
	if _, bounded := ctx.Deadline(); !bounded {
		return invalidPostgresInstanceFence()
	}
	_, err := withInterruptedManagedPostgresFence(
		commands,
		scope,
		bound,
		runtimeInput,
		volumeRoot,
		func(engine *backingfence.Executor, read interruptedManagedPostgresFenceReads) (executionplan.InterruptedManagedPostgresFenceObservation, error) {
			return executionplan.InterruptedManagedPostgresFenceObservation{},
				continueInterruptedManagedPostgresFenceShutdown(
					ctx,
					scope,
					bound,
					read,
					admit,
					engine.FencePostgresRollback,
				)
		},
	)
	return err
}

func continueInterruptedManagedPostgresFenceShutdown(
	ctx context.Context,
	scope executionplan.InterruptedManagedPostgresFenceScope,
	bound executionplan.BoundBackingChange,
	read interruptedManagedPostgresFenceReads,
	admit AdmitInterruptedManagedPostgresFenceShutdown,
	fence func(context.Context, backingfence.Target, backingfence.AdmitRollbackMutation, func(context.Context) error) (backingfence.Observation, error),
) error {
	original, transition := *bound.ManagedPredecessor, bound.ManagedEndpoint.Transition
	sealed, err := transition.Seal()
	if err != nil {
		return err
	}
	digest := sealed.BeforeDigest()
	if transition.Before != original.Route || hex.EncodeToString(digest[:]) != original.ConfigSHA256 {
		return invalidPostgresInstanceFence()
	}
	verify := func(ctx context.Context) error {
		return verifyInterruptedManagedPostgresRunningFence(ctx, original, read)
	}
	if err := verify(ctx); err != nil {
		return err
	}
	checkedAt := time.Now().UTC()
	if checkedAt.Before(scope.DisableAt) || ctx.Err() != nil {
		return invalidPostgresInstanceFence()
	}
	fresh, admitted, err := admit(ctx, checkedAt)
	if err != nil {
		return err
	}
	if !matchesInterruptedManagedPostgresShutdown(scope, admitted) {
		return invalidPostgresInstanceFence()
	}
	if !fresh {
		return nil
	}
	if now := time.Now(); admitted.ShutdownAt.Before(checkedAt) || admitted.ShutdownAt.After(now) ||
		!now.Before(admitted.ShutdownExpiresAt) || ctx.Err() != nil {
		return invalidPostgresInstanceFence()
	}
	ctx, cancel := context.WithDeadline(ctx, admitted.ShutdownExpiresAt)
	defer cancel()
	spent := false
	_, err = fence(
		ctx,
		original.Primary,
		func(ctx context.Context, action backingfence.Action, target backingfence.Target) (bool, error) {
			if target != original.Primary || spent || ctx.Err() != nil {
				return false, invalidPostgresInstanceFence()
			}
			switch action {
			case backingfence.DisableRestart:
				return false, nil
			case backingfence.RequestShutdown:
				spent = true
				return true, nil
			default:
				return false, invalidPostgresInstanceFence()
			}
		},
		verify,
	)
	if err == nil && !spent {
		return invalidPostgresInstanceFence()
	}
	return err
}

func matchesInterruptedManagedPostgresShutdown(before, after executionplan.InterruptedManagedPostgresFenceScope) bool {
	return after.Forward.StartedAt != nil && before.Forward.StartedAt != nil &&
		workexecution.SameAssignment(
			before.Forward,
			after.Forward,
		) && after.Forward.StartedAt.Equal(*before.Forward.StartedAt) &&
		after.Replacement == before.Replacement && after.GrantRevision == before.GrantRevision &&
		after.DisableRevision == before.DisableRevision && after.DisableAt.Equal(before.DisableAt) &&
		after.ShutdownRevision > before.DisableRevision &&
		after.ShutdownExpiresAt.Equal(after.ShutdownAt.Add(executionplan.ManagedPostgresFenceShutdownWindow)) &&
		validInterruptedManagedPostgresFenceTiming(after)
}

func verifyInterruptedManagedPostgresRunningFence(ctx context.Context, original backingchange.ManagedPostgresTopology,
	read interruptedManagedPostgresFenceReads,
) error {
	before, storage, err := read.original(ctx)
	if err != nil {
		return err
	}
	if before.Status != backingfence.Running || !before.RestartDisabled ||
		before.ContainerID != original.Primary.ContainerID ||
		!before.StartedAt.Equal(original.Primary.StartedAt) ||
		storage != original.PrimaryStorage {
		return invalidPostgresInstanceFence()
	}
	if err := read.dormant(ctx); err != nil {
		return err
	}
	route, err := read.route(ctx)
	if err != nil {
		return err
	}
	if !route.Converged(original.Route.Generation) {
		return invalidPostgresInstanceFence()
	}
	if err := read.dormant(ctx); err != nil {
		return err
	}
	after, afterStorage, err := read.original(ctx)
	if err != nil {
		return err
	}
	if after != before || afterStorage != storage {
		return invalidPostgresInstanceFence()
	}
	return ctx.Err()
}
