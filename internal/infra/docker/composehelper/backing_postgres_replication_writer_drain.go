package composehelper

import (
	"context"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/runner"
)

type PostgresReplicationWriterDrain struct {
	Fence     PostgresReplicationWriterFence
	Isolation backingchange.PostgresReplicationWriterFenceObservation
	Intent    backingchange.PostgresReplicationWriterDrainIntent
}

type AdmitPostgresReplicationWriterDrain func(context.Context, backingchange.PostgresReplicationWriterDrainPreflight) (
	backingchange.PostgresReplicationWriterDrainGrant, error,
)

type postgresWriterDrainEffects struct {
	inspect   func(context.Context) error
	census    func(context.Context) (postgresWriterDrainCensusResult, error)
	terminate func(context.Context, backingchange.PostgresReplicationWriterDrainGrant) error
}

// DrainPostgresReplicationWriters terminates only the exact surviving remote
// clients after serving isolation. An empty census is reported without a grant.
func DrainPostgresReplicationWriters(
	ctx context.Context,
	commands runner.Runner,
	input PostgresReplicationWriterDrain,
	admit AdmitPostgresReplicationWriterDrain,
) (backingchange.PostgresReplicationWriterDrainObservation, error) {
	var zero backingchange.PostgresReplicationWriterDrainObservation
	if admit == nil {
		return zero, invalidReplicationProbe()
	}
	effects, err := input.effects(ctx, commands)
	if err != nil {
		return zero, err
	}
	ctx, cancel := context.WithTimeout(ctx, 40*time.Second)
	defer cancel()
	return drainPostgresReplicationWriters(ctx, input.Intent, effects, admit)
}

// ObservePostgresReplicationWriterDrain only checks the physical state after
// a consumed grant. It cannot issue another SQL termination.
func ObservePostgresReplicationWriterDrain(
	ctx context.Context,
	commands runner.Runner,
	input PostgresReplicationWriterDrain,
	grant backingchange.PostgresReplicationWriterDrainGrant,
) (backingchange.PostgresReplicationWriterDrainObservation, error) {
	var zero backingchange.PostgresReplicationWriterDrainObservation
	if !grant.Replay || !validPostgresWriterDrainGrant(grant, input.Intent) {
		return zero, invalidReplicationProbe()
	}
	effects, err := input.effects(ctx, commands)
	if err != nil {
		return zero, err
	}
	return readPostgresWriterDrain(ctx, input.Intent, grant.Revision, effects)
}

func (input PostgresReplicationWriterDrain) effects(
	ctx context.Context,
	commands runner.Runner,
) (postgresWriterDrainEffects, error) {
	var zero postgresWriterDrainEffects
	pending := input.Fence.Probe.Cutover.Pending
	proof, err := input.Isolation.Reference()
	if ctx == nil || commands == nil || pending == nil || pending.Step != backingchange.FenceOriginal || err != nil ||
		input.Intent.Fence != input.Fence.Intent || input.Intent.Validate(input.Isolation) != nil {
		return zero, invalidReplicationProbe()
	}
	id := input.Fence.Intent.Original.Target.ContainerID
	return postgresWriterDrainEffects{
		inspect: func(ctx context.Context) error {
			return ConfirmPostgresReplicationWriterFence(ctx, commands, input.Fence, input.Isolation, proof)
		},
		census: func(ctx context.Context) (postgresWriterDrainCensusResult, error) {
			return readPostgresWriterDrainCensus(ctx, commands, id)
		},
		terminate: func(ctx context.Context, grant backingchange.PostgresReplicationWriterDrainGrant) error {
			return terminatePostgresWriterDrainBackends(ctx, commands, id, grant)
		},
	}, nil
}

func drainPostgresReplicationWriters(ctx context.Context, intent backingchange.PostgresReplicationWriterDrainIntent,
	effects postgresWriterDrainEffects, admit AdmitPostgresReplicationWriterDrain,
) (backingchange.PostgresReplicationWriterDrainObservation, error) {
	var zero backingchange.PostgresReplicationWriterDrainObservation
	if err := effects.inspect(ctx); err != nil {
		return zero, err
	}
	census, err := effects.census(ctx)
	if err != nil {
		return zero, err
	}
	if len(census.Backends) == 0 {
		return readPostgresWriterDrain(ctx, intent, 0, effects)
	}
	preflight := backingchange.PostgresReplicationWriterDrainPreflight{Intent: intent, Backends: census.Backends,
		NoLocalWriters: census.NoLocalWriters, NoPreparedTransactions: census.NoPreparedTransactions,
		NoLogicalWriters: census.NoLogicalWriters, ObservedAt: time.Now().UTC()}
	if err := preflight.Validate(); err != nil {
		return zero, err
	}
	grant, err := admit(ctx, preflight)
	if err != nil {
		return zero, err
	}
	if grant.Replay || !validPostgresWriterDrainGrant(grant, intent) || !grant.Preflight.Equal(preflight) {
		return zero, invalidReplicationProbe()
	}
	dispatch, cancel := context.WithDeadline(ctx, grant.ExpiresAt)
	defer cancel()
	if err := effects.inspect(dispatch); err != nil {
		return zero, err
	}
	if err := dispatch.Err(); err != nil {
		return zero, err
	}
	// The guarded SQL statement checks the current backend identities again.
	// A lost Docker response only permits a new census under the same grant.
	_ = effects.terminate(dispatch, grant)
	return readPostgresWriterDrain(ctx, intent, grant.Revision, effects)
}

func readPostgresWriterDrain(
	ctx context.Context,
	intent backingchange.PostgresReplicationWriterDrainIntent,
	grantRevision int64,
	effects postgresWriterDrainEffects,
) (backingchange.PostgresReplicationWriterDrainObservation, error) {
	var zero backingchange.PostgresReplicationWriterDrainObservation
	if err := effects.inspect(ctx); err != nil {
		return zero, err
	}
	bounded, cancel := context.WithTimeout(ctx, 8*time.Second)
	defer cancel()
	check := time.NewTimer(0)
	defer check.Stop()
	for {
		select {
		case <-bounded.Done():
			return zero, bounded.Err()
		case <-check.C:
		}
		observed, err := effects.census(bounded)
		if err != nil {
			return zero, err
		}
		if len(observed.Backends) != 0 {
			if grantRevision == 0 {
				return zero, invalidReplicationProbe()
			}
			check.Reset(100 * time.Millisecond)
			continue
		}
		if err := effects.inspect(ctx); err != nil {
			return zero, err
		}
		if err := ctx.Err(); err != nil {
			return zero, err
		}
		return backingchange.PostgresReplicationWriterDrainObservation{Intent: intent, GrantRevision: grantRevision,
			NoRemoteWriters: true, NoLocalWriters: observed.NoLocalWriters, NoPreparedTransactions: observed.NoPreparedTransactions,
			NoLogicalWriters: observed.NoLogicalWriters, ObservedAt: time.Now().UTC()}, nil
	}
}

func validPostgresWriterDrainGrant(
	grant backingchange.PostgresReplicationWriterDrainGrant,
	intent backingchange.PostgresReplicationWriterDrainIntent,
) bool {
	p := grant.Preflight
	return p.Intent == intent && len(p.Backends) > 0 && p.Validate() == nil &&
		grant.Revision > intent.IsolationRevision && !grant.AdmittedAt.Before(p.ObservedAt) && !grant.AdmittedAt.After(time.Now()) &&
		grant.ExpiresAt.After(
			grant.AdmittedAt,
		) && grant.ExpiresAt.Sub(grant.AdmittedAt) <= backingchange.PostgresReplicationWriterDrainWindow
}
