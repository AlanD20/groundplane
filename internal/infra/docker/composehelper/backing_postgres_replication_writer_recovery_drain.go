package composehelper

import (
	"context"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/runner"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
)

// ObserveInterruptedPostgresReplicationWriterRecoveryDrain refreshes the
// isolated primary census after the earlier SQL windows have closed.
func ObserveInterruptedPostgresReplicationWriterRecoveryDrain(
	ctx context.Context,
	commands runner.Runner,
	input PostgresReplicationWriterFenceInterruptionInput,
	accepted backingchange.PostgresReplicationWriterFenceRecoveryObservation,
	previous *backingchange.PostgresReplicationWriterRecoveryDrainGrant,
) (backingchange.PostgresReplicationWriterFenceRecoveryObservation, error) {
	if ctx == nil || commands == nil || !validInterruptedPostgresWriterDrainBasis(input, accepted, previous) {
		return backingchange.PostgresReplicationWriterFenceRecoveryObservation{}, invalidReplicationProbe()
	}
	ctx, cancel := context.WithTimeout(ctx, 40*time.Second)
	defer cancel()
	return readInterruptedPostgresWriterRecoveryDrain(
		ctx,
		accepted,
		interruptedPostgresWriterRecoveryDrainObserve(commands, input, previous),
	)
}

// DrainInterruptedPostgresReplicationWriters uses a single replacement grant.
// The original drain grant only establishes the historical SQL exclusion.
func DrainInterruptedPostgresReplicationWriters(
	ctx context.Context,
	commands runner.Runner,
	input PostgresReplicationWriterFenceInterruptionInput,
	accepted backingchange.PostgresReplicationWriterFenceRecoveryObservation,
	previous *backingchange.PostgresReplicationWriterRecoveryDrainGrant,
	grant backingchange.PostgresReplicationWriterRecoveryDrainGrant,
) (backingchange.PostgresReplicationWriterRecoveryDrainReceipt, error) {
	var zero backingchange.PostgresReplicationWriterRecoveryDrainReceipt
	original := input.Fence.Probe.Standby.Scope.Attempt.Executor
	if ctx == nil || commands == nil || !validInterruptedPostgresWriterDrainBasis(input, accepted, previous) ||
		grant.ObservationEvidence.ID != input.Fence.Intent.Effect.Plan.ID || grant.AdmittedAt.After(time.Now()) ||
		grant.Validate(
			original,
			input.Actor,
			accepted,
		) != nil || !validInterruptedPostgresWriterDrainObservation(input, grant.Preflight) ||
		previous != nil && previous.Revision != grant.PriorRevision ||
		!grant.Replay && previous == nil && grant.PriorRevision != 0 {
		return zero, invalidReplicationProbe()
	}
	ctx, cancel := context.WithTimeout(ctx, 40*time.Second)
	defer cancel()
	id := input.Fence.Intent.Original.Target.ContainerID
	effects := interruptedPostgresWriterRecoveryDrainEffects{
		observe: interruptedPostgresWriterRecoveryDrainObserve(commands, input, previous),
		confirmExpired: func(ctx context.Context) error {
			return confirmExpiredPostgresWriterDrainExited(ctx, commands, id, grant.Revision, grant.ExpiresAt)
		},
		terminate: func(ctx context.Context) error {
			if err := input.Fence.ConfirmClaim(ctx, input.Fence.Probe.Standby.Scope.Attempt); err != nil {
				return err
			}
			return terminateApprovedPostgresWriterBackends(
				ctx,
				commands,
				id,
				grant.Revision,
				grant.ExpiresAt,
				grant.Preflight.Backends,
			)
		},
	}
	receipt, err := drainInterruptedPostgresReplicationWriters(ctx, grant, input.Actor, effects)
	if err != nil {
		return zero, err
	}
	if receipt.Validate(grant, input.Actor) != nil ||
		!validInterruptedPostgresWriterDrainObservation(input, receipt.Observed) {
		return zero, invalidReplicationProbe()
	}
	return receipt, nil
}

func validInterruptedPostgresWriterDrainBasis(input PostgresReplicationWriterFenceInterruptionInput,
	accepted backingchange.PostgresReplicationWriterFenceRecoveryObservation,
	previous *backingchange.PostgresReplicationWriterRecoveryDrainGrant,
) bool {
	if !input.Grant.Replay || input.IsolationRevision <= input.Grant.Revision ||
		!validInterruptedPostgresWriterDrainObservation(input, accepted) ||
		input.DrainGrant != nil && !input.DrainGrant.Replay {
		return false
	}
	if previous == nil {
		return true
	}
	if !previous.Replay || previous.ObservationEvidence.ID != input.Fence.Intent.Effect.Plan.ID ||
		previous.Validate(input.Fence.Probe.Standby.Scope.Attempt.Executor, input.Actor, previous.Preflight) != nil ||
		!validInterruptedPostgresWriterDrainObservation(input, previous.Preflight) {
		return false
	}
	// An earlier replacement may have received this grant before the current
	// replacement recorded its own immutable observation.
	if accepted.ObservedAt.After(previous.Preflight.ObservedAt) {
		return accepted.MatchesIsolatedWriter(previous.Preflight)
	}
	return previous.Preflight.MatchesIsolatedWriter(accepted)
}

func validInterruptedPostgresWriterDrainObservation(input PostgresReplicationWriterFenceInterruptionInput,
	observed backingchange.PostgresReplicationWriterFenceRecoveryObservation,
) bool {
	fence := input.Fence
	return observed.State == backingchange.PostgresReplicationWriterIsolated &&
		observed.Validate(fence.Probe.Standby.Scope.Attempt, fence.Probe.Verified, fence.Intent, input.Grant,
			input.Isolation, input.IsolationRevision, input.DrainGrant, input.Drain, input.DrainRevision) == nil
}

func interruptedPostgresWriterRecoveryDrainObserve(commands runner.Runner,
	input PostgresReplicationWriterFenceInterruptionInput,
	previous *backingchange.PostgresReplicationWriterRecoveryDrainGrant,
) func(context.Context) (backingchange.PostgresReplicationWriterFenceRecoveryObservation, error) {
	return func(ctx context.Context) (backingchange.PostgresReplicationWriterFenceRecoveryObservation, error) {
		observed, err := ObserveInterruptedPostgresReplicationWriterFence(ctx, commands, input)
		if err != nil {
			return backingchange.PostgresReplicationWriterFenceRecoveryObservation{}, err
		}
		id := input.Fence.Intent.Original.Target.ContainerID
		if input.DrainGrant != nil {
			if err := confirmInterruptedPostgresWriterDrainExited(ctx, commands, id, *input.DrainGrant); err != nil {
				return backingchange.PostgresReplicationWriterFenceRecoveryObservation{}, err
			}
		}
		if previous != nil {
			if err := confirmExpiredPostgresWriterDrainExited(ctx, commands, id, previous.Revision, previous.ExpiresAt); err != nil {
				return backingchange.PostgresReplicationWriterFenceRecoveryObservation{}, err
			}
		}
		if err := input.Fence.ConfirmClaim(ctx, input.Fence.Probe.Standby.Scope.Attempt); err != nil {
			return backingchange.PostgresReplicationWriterFenceRecoveryObservation{}, err
		}
		return observed, nil
	}
}

type interruptedPostgresWriterRecoveryDrainEffects struct {
	observe        func(context.Context) (backingchange.PostgresReplicationWriterFenceRecoveryObservation, error)
	confirmExpired func(context.Context) error
	terminate      func(context.Context) error
}

func drainInterruptedPostgresReplicationWriters(
	ctx context.Context,
	grant backingchange.PostgresReplicationWriterRecoveryDrainGrant,
	actor workexecution.Identity,
	effects interruptedPostgresWriterRecoveryDrainEffects,
) (backingchange.PostgresReplicationWriterRecoveryDrainReceipt, error) {
	var zero backingchange.PostgresReplicationWriterRecoveryDrainReceipt
	readback := grant.Replay || !time.Now().Before(grant.ExpiresAt)
	if readback {
		if err := effects.confirmExpired(ctx); err != nil {
			return zero, err
		}
	}
	current, err := readInterruptedPostgresWriterRecoveryDrain(ctx, grant.Preflight, effects.observe)
	if err != nil || !postgresWriterRecoveryBackendsSubset(current.Backends, grant.Preflight.Backends) {
		return zero, invalidReplicationProbe()
	}
	if readback {
		if !current.Drained() {
			return zero, invalidReplicationProbe()
		}
	} else if !current.Drained() {
		dispatch, cancel := context.WithDeadline(ctx, grant.ExpiresAt)
		if dispatch.Err() == nil {
			// A failed response may follow a successful signal. Only the separate
			// census can establish success, and this invocation never signals again.
			_ = effects.terminate(dispatch)
		}
		cancel()
		current, err = readInterruptedPostgresWriterRecoveryDrain(ctx, current, effects.observe)
		if err != nil || !current.Drained() {
			return zero, invalidReplicationProbe()
		}
	}
	if ctx.Err() != nil {
		return zero, invalidReplicationProbe()
	}
	return backingchange.PostgresReplicationWriterRecoveryDrainReceipt{
		GrantRevision: grant.Revision, Actor: actor, Observed: current,
	}, nil
}

func readInterruptedPostgresWriterRecoveryDrain(ctx context.Context,
	prior backingchange.PostgresReplicationWriterFenceRecoveryObservation,
	observe func(context.Context) (backingchange.PostgresReplicationWriterFenceRecoveryObservation, error),
) (backingchange.PostgresReplicationWriterFenceRecoveryObservation, error) {
	current, err := observe(ctx)
	if err != nil || !current.ContinuesIsolatedWriter(prior) || ctx.Err() != nil {
		return backingchange.PostgresReplicationWriterFenceRecoveryObservation{}, invalidReplicationProbe()
	}
	return current, nil
}

func postgresWriterRecoveryBackendsSubset(current, approved []backingchange.PostgresReplicationWriterBackend) bool {
	index := 0
	for _, backend := range current {
		for index < len(approved) && approved[index].PID < backend.PID {
			index++
		}
		if index == len(approved) || approved[index] != backend {
			return false
		}
		index++
	}
	return true
}
