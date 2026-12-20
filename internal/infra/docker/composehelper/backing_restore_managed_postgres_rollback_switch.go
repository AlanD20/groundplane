package composehelper

import (
	"context"
	"encoding/hex"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/backingendpoint"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/runner"
	"github.com/AlanD20/groundplane/internal/infra/docker/backingfence"
	"github.com/AlanD20/groundplane/internal/infra/docker/backingproxy"
	"github.com/AlanD20/groundplane/pkg/errs"
)

type ManagedPostgresRollbackOriginalSwitchGrant struct {
	Effect           backingchange.RollbackEffect
	Revision         int64
	DispatchRevision int64
	AdmittedAt       time.Time
	OriginalArtifact []byte
	Takeover         *executionplan.ManagedPostgresRollbackSwitchTakeoverScope
}

type ManagedPostgresRollbackOriginalSwitchReadback = executionplan.ManagedPostgresRollbackSwitchObservation

// A fresh reply admits one Envoy mutation. A replay only authorizes observation
// of the exact transition associated with the returned dispatch revision.
type ManagedPostgresRollbackOriginalSwitchDispatch func(context.Context) (revision int64, fresh bool, err error)

// SwitchManagedPostgresRollbackOriginal keeps the stable listener and selects
// its exact retained PostgreSQL primary. The caller authenticates the grant and
// holds the local rollback lifecycle claim across all reads and activation.
func SwitchManagedPostgresRollbackOriginal(
	ctx context.Context,
	commands runner.Runner,
	input ManagedPostgresRollbackFenceInput,
	grant ManagedPostgresRollbackOriginalSwitchGrant,
	authorize ManagedPostgresRollbackOriginalSwitchDispatch,
) (ManagedPostgresRollbackOriginalSwitchReadback, error) {
	var zero ManagedPostgresRollbackOriginalSwitchReadback
	if ctx == nil || commands == nil || ctx.Err() != nil {
		return zero, invalidManagedPostgresRollbackOriginalSwitch()
	}
	if _, bounded := ctx.Deadline(); !bounded || !time.Now().Before(input.Attempt.Deadline) ||
		(grant.DispatchRevision == 0 && authorize == nil) {
		return zero, invalidManagedPostgresRollbackOriginalSwitch()
	}
	spec, err := openManagedPostgresRollbackOriginalSwitch(input, grant)
	if err != nil {
		return zero, err
	}
	ctx, cancel := context.WithDeadline(ctx, input.Attempt.Deadline)
	defer cancel()
	return withManagedPostgresRollbackOriginalSwitch(
		ctx,
		commands,
		input,
		spec,
		func(runtime managedPostgresRollbackSwitchRuntime) (ManagedPostgresRollbackOriginalSwitchReadback, error) {
			effects := managedPostgresRollbackOriginalSwitchEffects{
				managedPostgresRollbackOriginalSwitchReads: runtime.read,
				switchRoute: runtime.switchRoute,
			}
			return switchManagedPostgresRollbackOriginal(ctx, input, grant, authorize, effects)
		},
	)
}

type managedPostgresRollbackSwitchRuntime struct {
	proxy      *backingproxy.Executor
	selected   backingproxy.Selection
	transition backingendpoint.ManagedTransition
	read       managedPostgresRollbackOriginalSwitchReads
}

func (runtime managedPostgresRollbackSwitchRuntime) switchRoute(
	ctx context.Context,
	admit func(context.Context) error,
) (backingproxy.Receipt, error) {
	return runtime.proxy.Switch(
		ctx,
		runtime.selected,
		runtime.transition,
		func(ctx context.Context, candidate backingproxy.Selection, requested backingendpoint.ManagedTransition) error {
			if runtime.selected != candidate || requested != runtime.transition {
				return invalidManagedPostgresRollbackOriginalSwitch()
			}
			return admit(ctx)
		},
	)
}

func withManagedPostgresRollbackOriginalSwitch(
	ctx context.Context,
	commands runner.Runner,
	input ManagedPostgresRollbackFenceInput,
	spec dormantPostgresSpec,
	run func(managedPostgresRollbackSwitchRuntime) (ManagedPostgresRollbackOriginalSwitchReadback, error),
) (_ ManagedPostgresRollbackOriginalSwitchReadback, resultErr error) {
	var zero ManagedPostgresRollbackOriginalSwitchReadback
	engine, err := backingfence.New(input.VolumeRoot)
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
	saved := input.Assignment
	local := postgresRollbackAgentRunner{Runner: commands}
	host := managedPostgresRecoveryOriginalHost{
		topology:       saved.Original,
		previousExitAt: saved.OriginalFence.FinishedAt,
		spec:           spec,
		commands:       local,
	}
	selected := managedPostgresRollbackFenceProxy(saved)
	selected.Destination.StartedAt, selected.DestinationEndpointID = saved.Started.OriginalStartedAt, saved.Started.OriginalEndpointID
	started := StartedPostgresRestore{
		Prepared:  executionplan.DormantBackingCandidate{ContainerID: saved.Started.OriginalContainerID},
		StartedAt: saved.Started.OriginalStartedAt, EndpointID: saved.Started.OriginalEndpointID,
		Address: saved.Current.SpareIP.String(),
	}
	transition := saved.Authority.Reverse
	check := func(ctx context.Context) (string, error) {
		return inspectManagedPostgresRollbackSwitchPrimary(ctx, host, engine, input, started)
	}
	physical := func(ctx context.Context) error {
		status, err := check(ctx)
		if err == nil && status != "healthy" {
			return postgresRestoreUnhealthy()
		}
		return err
	}
	route := func(ctx context.Context) (backingendpoint.ManagedObservation, error) {
		return proxy.Inspect(ctx, selected, transition)
	}
	return run(managedPostgresRollbackSwitchRuntime{proxy: proxy, selected: selected, transition: transition,
		read: managedPostgresRollbackOriginalSwitchReads{
			physical: physical,
			writable: func(ctx context.Context) (ServingPostgresRestore, error) {
				return verifyManagedPostgresHealthyCandidate(ctx, local, started, check)
			},
			route: route,
			reconcile: func(ctx context.Context) (backingproxy.Receipt, error) {
				return proxy.ReconcileSwitch(ctx, selected, transition)
			},
			replicationCleanup: func(ctx context.Context, retire bool) error {
				proof := saved.OriginalReplicationCleanup
				if proof == nil {
					return nil
				}
				originalID := saved.Started.OriginalContainerID
				if !retire {
					return VerifyPostgresReplicationRollbackArtifactsRetired(
						ctx,
						commands,
						input.VolumeRoot,
						originalID,
						*proof,
						physical,
					)
				}
				confirm := func(ctx context.Context) error {
					seen, err := route(ctx)
					if err != nil {
						return err
					}
					if seen != saved.Started.Route || !seen.Converged(transition.Before.Generation) {
						return invalidManagedPostgresRollbackOriginalSwitch()
					}
					return physical(ctx)
				}
				return RetirePostgresReplicationRollbackArtifacts(
					ctx,
					commands,
					input.VolumeRoot,
					originalID,
					*proof,
					confirm,
				)
			},
		},
	})
}

func openManagedPostgresRollbackOriginalSwitch(input ManagedPostgresRollbackFenceInput,
	grant ManagedPostgresRollbackOriginalSwitchGrant,
) (dormantPostgresSpec, error) {
	var zero dormantPostgresSpec
	saved, attempt := input.Assignment, input.Attempt
	now := time.Now()
	if grant.Takeover != nil || saved.Started == nil || saved.StartedRevision != saved.CheckpointRevision ||
		grant.Revision <= saved.StartedRevision ||
		(grant.DispatchRevision != 0 && grant.DispatchRevision <= grant.Revision) ||
		grant.AdmittedAt.Location() != time.UTC ||
		grant.AdmittedAt.IsZero() ||
		grant.AdmittedAt.Before(saved.Started.ObservedAt) ||
		grant.AdmittedAt.After(now) ||
		!grant.AdmittedAt.Before(attempt.Deadline) {
		return zero, invalidManagedPostgresRollbackOriginalSwitch()
	}
	effect, err := executionplan.ManagedPostgresRollbackSwitchEffect(saved)
	if err != nil || effect != grant.Effect {
		return zero, invalidManagedPostgresRollbackOriginalSwitch()
	}
	return openManagedPostgresRollbackSwitchArtifact(input, grant.OriginalArtifact)
}

func openManagedPostgresRollbackSwitchArtifact(
	input ManagedPostgresRollbackFenceInput,
	artifact []byte,
) (dormantPostgresSpec, error) {
	wire, err := executionplan.EncodeManagedPostgresRollbackAssignment(input.Attempt, input.Assignment)
	if err != nil {
		return dormantPostgresSpec{}, err
	}
	clear(wire.GetManagedPostgresRollback())
	return openManagedPostgresRollbackOriginalArtifact(input, artifact)
}

type managedPostgresRollbackOriginalSwitchEffects struct {
	managedPostgresRollbackOriginalSwitchReads
	switchRoute func(context.Context, func(context.Context) error) (backingproxy.Receipt, error)
}

type managedPostgresRollbackOriginalSwitchReads struct {
	physical           func(context.Context) error
	writable           func(context.Context) (ServingPostgresRestore, error)
	route              func(context.Context) (backingendpoint.ManagedObservation, error)
	reconcile          func(context.Context) (backingproxy.Receipt, error)
	replicationCleanup func(ctx context.Context, retire bool) error
}

func (read managedPostgresRollbackOriginalSwitchReads) checkReplicationCleanup(ctx context.Context, retire bool) error {
	if read.replicationCleanup == nil {
		return nil
	}
	return read.replicationCleanup(ctx, retire)
}

func switchManagedPostgresRollbackOriginal(ctx context.Context, input ManagedPostgresRollbackFenceInput,
	grant ManagedPostgresRollbackOriginalSwitchGrant, authorize ManagedPostgresRollbackOriginalSwitchDispatch,
	effects managedPostgresRollbackOriginalSwitchEffects,
) (ManagedPostgresRollbackOriginalSwitchReadback, error) {
	var zero ManagedPostgresRollbackOriginalSwitchReadback
	saved := input.Assignment
	transition := saved.Authority.Reverse
	sealed, err := transition.Seal()
	if err != nil {
		return zero, err
	}
	primary, err := effects.writable(ctx)
	if err != nil {
		return zero, err
	}
	dispatchRev := grant.DispatchRevision
	var receipt backingproxy.Receipt
	if dispatchRev > 0 {
		// A consumed dispatch means cleanup already succeeded. Recovery must
		// prove absence before crediting the switch without issuing SQL writes.
		if err := effects.checkReplicationCleanup(ctx, false); err != nil {
			return zero, err
		}
		receipt, err = effects.reconcile(ctx)
	} else {
		route, err := effects.route(ctx)
		if err != nil {
			return zero, err
		}
		if route != saved.Started.Route || !route.Converged(transition.Before.Generation) {
			return zero, invalidManagedPostgresRollbackOriginalSwitch()
		}
		if err := effects.checkReplicationCleanup(ctx, true); err != nil {
			return zero, err
		}
		var priorDispatch bool
		receipt, err = effects.switchRoute(ctx, func(ctx context.Context) error {
			if err := effects.physical(ctx); err != nil {
				return err
			}
			revision, fresh, err := authorize(ctx)
			if err != nil {
				return err
			}
			if revision <= grant.Revision || dispatchRev != 0 {
				return invalidManagedPostgresRollbackOriginalSwitch()
			}
			dispatchRev = revision
			if !fresh {
				priorDispatch = true
				return invalidManagedPostgresRollbackOriginalSwitch()
			}
			return effects.physical(ctx)
		})
		if priorDispatch {
			receipt, err = effects.reconcile(ctx)
		}
		if err != nil {
			return zero, err
		}
	}
	if err != nil {
		return zero, err
	}
	return confirmManagedPostgresRollbackOriginalSwitch(ctx, input, grant, dispatchRev, primary, receipt,
		grant.AdmittedAt, input.Attempt.Deadline, sealed, effects.managedPostgresRollbackOriginalSwitchReads)
}

func confirmManagedPostgresRollbackOriginalSwitch(
	ctx context.Context,
	input ManagedPostgresRollbackFenceInput,
	grant ManagedPostgresRollbackOriginalSwitchGrant,
	dispatchRev int64,
	primary ServingPostgresRestore,
	receipt backingproxy.Receipt,
	observedAfter, until time.Time,
	sealed backingendpoint.SealedManagedTransition,
	read managedPostgresRollbackOriginalSwitchReads,
) (ManagedPostgresRollbackOriginalSwitchReadback, error) {
	var zero ManagedPostgresRollbackOriginalSwitchReadback
	saved, transition := input.Assignment, input.Assignment.Authority.Reverse
	digest := sealed.AfterDigest()
	if dispatchRev <= grant.Revision || receipt.ContainerID != saved.Current.Proxy.ContainerID ||
		receipt.StartedAt != saved.Current.Proxy.StartedAt || receipt.ConfigSHA256 != hex.EncodeToString(digest[:]) ||
		!receipt.Observation.Converged(transition.After.Generation) {
		return zero, invalidManagedPostgresRollbackOriginalSwitch()
	}
	stillPrimary, err := read.writable(ctx)
	if err != nil {
		return zero, err
	}
	route, err := read.route(ctx)
	if err != nil {
		return zero, err
	}
	if err := read.physical(ctx); err != nil {
		return zero, err
	}
	at := time.Now().UTC()
	if stillPrimary.Started != primary.Started || stillPrimary.ServerVersion != primary.ServerVersion ||
		stillPrimary.PostmasterStartedAt != primary.PostmasterStartedAt || route != receipt.Observation ||
		at.Before(observedAfter) || !at.Before(until) || ctx.Err() != nil {
		return zero, invalidManagedPostgresRollbackOriginalSwitch()
	}
	return ManagedPostgresRollbackOriginalSwitchReadback{
		GrantRevision: grant.Revision, DispatchRevision: dispatchRev, StartedRevision: saved.StartedRevision, StartedProof: saved.StartedProof,
		OriginalContainerID: saved.Started.OriginalContainerID, OriginalStartedAt: saved.Started.OriginalStartedAt,
		OriginalEndpointID: saved.Started.OriginalEndpointID, Route: route, ConfigSHA256: receipt.ConfigSHA256, ObservedAt: at,
	}, nil
}

func inspectManagedPostgresRollbackSwitchPrimary(
	ctx context.Context,
	host managedPostgresRecoveryOriginalHost,
	engine *backingfence.Executor,
	input ManagedPostgresRollbackFenceInput,
	started StartedPostgresRestore,
) (string, error) {
	saved := input.Assignment
	fence := managedPostgresRollbackFenceObservation(saved.Started.Candidate)
	if err := inspectInterruptedManagedPostgresStartFence(ctx, engine, input.VolumeRoot, saved.Current, fence); err != nil {
		return "", err
	}
	current, err := inspectManagedPostgresRollbackOriginalStarted(ctx, host, engine, input)
	if err != nil {
		return "", err
	}
	if current.Primary.ContainerID != started.Prepared.ContainerID || current.Primary.StartedAt != started.StartedAt ||
		current.PrimaryEndpointID != started.EndpointID || current.PrimaryStorage != saved.Started.OriginalStorage {
		return "", invalidManagedPostgresRollbackOriginalSwitch()
	}
	if err := verifyManagedPostgresStartBridge(ctx, host.commands, host.spec.network, saved.Current, &started); err != nil {
		return "", err
	}
	actual, err := readManagedPostgresStartedContainer(ctx, host.commands, current.Primary.ContainerID)
	if err != nil {
		return "", err
	}
	endpoint, sameNetwork := host.selectedPrivateEndpoint(actual, true)
	if !sameNetwork || actual.State.StartedAt.UTC() != started.StartedAt || endpoint.EndpointID != started.EndpointID ||
		actual.State.Health == nil {
		return "", invalidManagedPostgresRollbackOriginalSwitch()
	}
	if err := inspectInterruptedManagedPostgresStartFence(ctx, engine, input.VolumeRoot, saved.Current, fence); err != nil {
		return "", err
	}
	return actual.State.Health.Status, nil
}

func invalidManagedPostgresRollbackOriginalSwitch() error {
	return errs.New(
		errs.KindStateConflict,
		"Managed PostgreSQL rollback switch requires the same writable original, fenced replacement and authenticated proxy dispatch",
	)
}
