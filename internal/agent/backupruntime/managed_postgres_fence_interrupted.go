package backupruntime

import (
	"context"
	"encoding/hex"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/backingendpoint"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/runner"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/docker/backingfence"
	"github.com/AlanD20/groundplane/internal/infra/docker/backingproxy"
	"github.com/AlanD20/groundplane/internal/infra/docker/composehelper"
	"github.com/AlanD20/groundplane/pkg/errs"
)

// ObserveInterruptedManagedPostgresFence reads the effects of the consumed
// shutdown under the replacement's local Work claim and observation timeout.
func ObserveInterruptedManagedPostgresFence(
	ctx context.Context,
	commands runner.Runner,
	scope executionplan.InterruptedManagedPostgresFenceScope,
	bound executionplan.BoundBackingChange,
	runtimeInput []byte,
	volumeRoot string,
) (executionplan.InterruptedManagedPostgresFenceObservation, error) {
	var zero executionplan.InterruptedManagedPostgresFenceObservation
	if ctx == nil || commands == nil || ctx.Err() != nil || scope.ShutdownRevision == 0 ||
		!validInterruptedManagedPostgresFence(scope, bound) {
		return zero, invalidPostgresInstanceFence()
	}
	if _, bounded := ctx.Deadline(); !bounded {
		return zero, invalidPostgresInstanceFence()
	}
	return withInterruptedManagedPostgresFence(
		commands,
		scope,
		bound,
		runtimeInput,
		volumeRoot,
		func(_ *backingfence.Executor, read interruptedManagedPostgresFenceReads) (executionplan.InterruptedManagedPostgresFenceObservation, error) {
			return readInterruptedManagedPostgresFence(
				ctx,
				scope,
				*bound.ManagedPredecessor,
				bound.ManagedEndpoint.Transition,
				read,
			)
		},
	)
}

func withInterruptedManagedPostgresFence(
	commands runner.Runner,
	scope executionplan.InterruptedManagedPostgresFenceScope,
	bound executionplan.BoundBackingChange,
	runtimeInput []byte,
	volumeRoot string,
	run func(*backingfence.Executor, interruptedManagedPostgresFenceReads) (executionplan.InterruptedManagedPostgresFenceObservation, error),
) (_ executionplan.InterruptedManagedPostgresFenceObservation, resultErr error) {
	var zero executionplan.InterruptedManagedPostgresFenceObservation
	engine, err := backingfence.New(volumeRoot)
	if err != nil {
		return zero, err
	}
	defer func() {
		if err := engine.Close(); err != nil {
			resultErr = errs.WrapJoined(errs.KindRequestFailed, resultErr, err)
		}
	}()
	proxy, err := backingproxy.New(commands)
	if err != nil {
		return zero, err
	}
	defer func() {
		if err := proxy.Close(); err != nil {
			resultErr = errs.WrapJoined(errs.KindRequestFailed, resultErr, err)
		}
	}()
	original, authority := *bound.ManagedPredecessor, *bound.ManagedEndpoint
	target := original.Primary
	selected := backingproxy.Selection{
		ProjectID:     target.ProjectID,
		EnvironmentID: target.EnvironmentID,
		Proxy:         backingproxy.Runtime(original.Proxy),
		Destination: backingproxy.Runtime{
			ContainerID:      target.ContainerID,
			StartedAt:        target.StartedAt,
			ImageID:          target.ImageID,
			ServiceID:        target.ServiceID,
			ComposeName:      target.ComposeName,
			AppliedPlanID:    target.AppliedPlanID,
			RenderGeneration: target.RenderGeneration,
		},
		ConsumerNetwork: backingproxy.Network(
			original.ConsumerNetwork,
		),
		ConsumerEndpointID: original.ConsumerEndpointID,
		ConsumerIP:         original.ConsumerIP,
		UpstreamNetwork:    backingproxy.Network(original.UpstreamNetwork),
	}
	return run(engine, interruptedManagedPostgresFenceReads{
		original: func(ctx context.Context) (backingfence.Observation, backingchange.PostgresStorageIdentity, error) {
			directory, err := composehelper.InspectPostgresRetainedData(ctx, volumeRoot, target)
			if err != nil {
				return backingfence.Observation{}, backingchange.PostgresStorageIdentity{}, err
			}
			observed, err := engine.Inspect(ctx, target)
			return observed, backingchange.PostgresStorageIdentity{
				Device: directory.Device,
				Inode:  directory.Inode,
			}, err
		},
		dormant: func(ctx context.Context) error {
			return composehelper.VerifyManagedPostgresFenceCandidate(ctx, commands, bound, runtimeInput, volumeRoot,
				*bound.VerifiedPostgresCandidate, *scope.Forward.StartedAt)
		},
		route: func(ctx context.Context) (backingendpoint.ManagedObservation, error) {
			return proxy.Inspect(ctx, selected, authority.Transition)
		},
	})
}

func validInterruptedManagedPostgresFence(
	scope executionplan.InterruptedManagedPostgresFenceScope,
	bound executionplan.BoundBackingChange,
) bool {
	attempt, actor, cutover := scope.Forward, scope.Replacement, bound.Cutover
	if attempt.StartedAt == nil || attempt.FinishedAt != nil || actor.Validate() != nil ||
		actor.Executor != workexecution.Agent ||
		actor.HostID != attempt.Executor.HostID ||
		actor.Generation <= attempt.Executor.Generation ||
		!workexecution.SameAssignment(bound.Attempt, attempt) ||
		bound.Attempt.FinishedAt != nil ||
		(bound.Attempt.StartedAt != nil && !bound.Attempt.StartedAt.Equal(*attempt.StartedAt)) ||
		bound.ManagedEndpoint == nil ||
		bound.ManagedPredecessor == nil ||
		bound.VerifiedPostgresCandidate == nil ||
		bound.StartedPostgresCandidate != nil ||
		cutover.Validate(bound.Plan) != nil ||
		cutover.Pending == nil ||
		len(cutover.Receipts) != 1 ||
		cutover.Pending.Step != backingchange.FenceOriginal ||
		scope.GrantRevision <= 0 ||
		scope.GrantRevision != bound.PendingGrantRevision ||
		!validInterruptedManagedPostgresFenceTiming(scope) {
		return false
	}
	candidate, err := bound.VerifiedPostgresCandidate.Generation()
	return err == nil && cutover.Receipts[0].Observed == candidate && cutover.Receipts[0].Proof == candidate.Runtime
}

func validInterruptedManagedPostgresFenceTiming(scope executionplan.InterruptedManagedPostgresFenceScope) bool {
	if (scope.DisableRevision == 0) != scope.DisableAt.IsZero() ||
		scope.DisableRevision != 0 &&
			(scope.DisableRevision <= scope.GrantRevision || scope.DisableAt.Location() != time.UTC ||
				scope.DisableAt.Before(*scope.Forward.StartedAt) || !scope.DisableAt.Before(scope.Forward.Deadline)) {
		return false
	}
	if scope.ShutdownRevision == 0 {
		return scope.DisableRevision > 0 && scope.ShutdownAt.IsZero() && scope.ShutdownExpiresAt.IsZero()
	}
	return scope.ShutdownRevision > max(scope.GrantRevision, scope.DisableRevision) &&
		scope.ShutdownAt.Location() == time.UTC && !scope.ShutdownAt.Before(*scope.Forward.StartedAt) &&
		!scope.ShutdownAt.Before(scope.DisableAt) && scope.ShutdownExpiresAt.Location() == time.UTC &&
		scope.ShutdownAt.Before(scope.ShutdownExpiresAt) && (scope.ShutdownExpiresAt.Equal(scope.Forward.Deadline) ||
		scope.DisableRevision > 0 && scope.ShutdownExpiresAt.Equal(scope.ShutdownAt.Add(executionplan.ManagedPostgresFenceShutdownWindow)))
}

type interruptedManagedPostgresFenceReads struct {
	original func(context.Context) (backingfence.Observation, backingchange.PostgresStorageIdentity, error)
	dormant  func(context.Context) error
	route    func(context.Context) (backingendpoint.ManagedObservation, error)
}

func readInterruptedManagedPostgresFence(
	ctx context.Context,
	scope executionplan.InterruptedManagedPostgresFenceScope,
	original backingchange.ManagedPostgresTopology,
	transition backingendpoint.ManagedTransition,
	read interruptedManagedPostgresFenceReads,
) (executionplan.InterruptedManagedPostgresFenceObservation, error) {
	var zero executionplan.InterruptedManagedPostgresFenceObservation
	sealed, err := transition.Seal()
	if err != nil {
		return zero, err
	}
	digest := sealed.BeforeDigest()
	if transition.Before != original.Route || hex.EncodeToString(digest[:]) != original.ConfigSHA256 {
		return zero, invalidPostgresInstanceFence()
	}
	before, storage, err := read.original(ctx)
	if err != nil {
		return zero, err
	}
	if before.Status != backingfence.Exited || !before.Fenced() || before.ExitCode != 0 ||
		before.ContainerID != original.Primary.ContainerID || !before.StartedAt.Equal(original.Primary.StartedAt) ||
		before.FinishedAt.Before(
			scope.ShutdownAt,
		) || !before.FinishedAt.Before(scope.ShutdownExpiresAt) || storage != original.PrimaryStorage {
		return zero, invalidPostgresInstanceFence()
	}
	if err := read.dormant(ctx); err != nil {
		return zero, err
	}
	route, err := read.route(ctx)
	if err != nil {
		return zero, err
	}
	if !route.Converged(original.Route.Generation) {
		return zero, invalidPostgresInstanceFence()
	}
	if err := read.dormant(ctx); err != nil {
		return zero, err
	}
	after, afterStorage, err := read.original(ctx)
	if err != nil {
		return zero, err
	}
	now := time.Now().UTC()
	if before != after || storage != afterStorage || now.Before(after.FinishedAt) || ctx.Err() != nil {
		return zero, invalidPostgresInstanceFence()
	}
	return executionplan.InterruptedManagedPostgresFenceObservation{
		Original: executionplan.PostgresRollbackFencedRuntime{
			ContainerID: before.ContainerID,
			StartedAt:   before.StartedAt.UTC(),
			FinishedAt:  before.FinishedAt.UTC(),
			Storage:     storage,
		},
		Route: route, ConfigSHA256: original.ConfigSHA256, ObservedAt: now,
	}, nil
}
