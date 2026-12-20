package composehelper

import (
	"context"
	"errors"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/postgres16protocol"
	"github.com/AlanD20/groundplane/internal/common/runner"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/docker/backingfence"
)

type PostgresReplicationWriterFenceInterruptionInput struct {
	Fence             PostgresReplicationWriterFence
	Grant             backingchange.PostgresReplicationWriterFenceGrant
	Isolation         backingchange.PostgresReplicationWriterFenceObservation
	IsolationRevision int64
	DrainGrant        *backingchange.PostgresReplicationWriterDrainGrant
	Drain             backingchange.PostgresReplicationWriterDrainObservation
	DrainRevision     int64
	Actor             workexecution.Identity
}

// ObserveInterruptedPostgresReplicationWriterFence reads the reviewed
// topology and the original primary's exact writer census under a replacement
// claim. It cannot change restart policy, endpoints, or database sessions.
func ObserveInterruptedPostgresReplicationWriterFence(ctx context.Context, commands runner.Runner,
	input PostgresReplicationWriterFenceInterruptionInput,
) (backingchange.PostgresReplicationWriterFenceRecoveryObservation, error) {
	return observeInterruptedPostgresReplicationWriterFenceAtStep(ctx, commands, input, backingchange.FenceOriginal)
}

func observeInterruptedPostgresReplicationWriterFenceAtStep(ctx context.Context, commands runner.Runner,
	input PostgresReplicationWriterFenceInterruptionInput, step backingchange.Step,
) (_ backingchange.PostgresReplicationWriterFenceRecoveryObservation, resultErr error) {
	var zero backingchange.PostgresReplicationWriterFenceRecoveryObservation
	fence := input.Fence
	pair, err := fence.Probe.open(step)
	attempt, actor := fence.Probe.Standby.Scope.Attempt, input.Actor
	if ctx == nil || commands == nil || fence.ConfirmClaim == nil || err != nil ||
		!matchesInterruptedPostgresWriterFenceStep(pair, input, step) ||
		attempt.Validate() != nil || attempt.StartedAt == nil || attempt.FinishedAt != nil ||
		attempt.Direction != workexecution.Forward || attempt.Executor.Executor != workexecution.Agent ||
		actor.Validate() != nil || actor.Executor != workexecution.Agent ||
		actor.HostID != attempt.Executor.HostID || actor.Generation <= attempt.Executor.Generation ||
		time.Now().Before(attempt.Deadline) ||
		fence.Intent.Validate(fence.Probe.Verified) != nil ||
		fence.Intent.Binding.Mode != pair.Plan.Mode {
		return zero, invalidReplicationProbe()
	}
	ctx, cancel := context.WithTimeout(ctx, 40*time.Second)
	defer cancel()
	executor, err := backingfence.New(fence.Probe.Standby.Scope.VolumeRoot)
	if err != nil {
		return zero, err
	}
	defer func() { resultErr = errors.Join(resultErr, executor.Close()) }()
	query := func(ctx context.Context, id string, kind replicationQuery) ([]byte, error) {
		return runPostgresReplicationQuery(ctx, commands, id, kind)
	}
	effects := interruptedPostgresWriterFenceEffects{
		inspect: func(ctx context.Context, state postgresWriterFenceState) error {
			return fence.inspectState(ctx, commands, pair, executor, state, nil)
		},
		identity: func(ctx context.Context) (postgres16protocol.ReplicationIdentity, error) {
			id := pair.Source.Target.ContainerID
			if err := requireInterruptedPostgresRecoveryState(ctx, query, id, "f"); err != nil {
				return postgres16protocol.ReplicationIdentity{}, err
			}
			return replicationIdentity(ctx, query, id)
		},
		standby: func(ctx context.Context) error {
			id := pair.Candidate.Target.ContainerID
			if err := requireInterruptedPostgresRecoveryState(ctx, query, id, "t"); err != nil {
				return err
			}
			identity, err := replicationIdentity(ctx, query, id)
			verified := fence.Probe.Verified.Observation.Replay
			floor := verified.Before
			floor.FlushLSN = verified.ReplayLSN
			if err != nil || !meetsPostgresReplicationFloor(identity, floor) {
				return invalidReplicationProbe()
			}
			return nil
		},
		census: func(ctx context.Context) (postgresWriterDrainCensusResult, error) {
			return readInterruptedPostgresWriterFenceCensus(ctx, commands, pair.Source.Target.ContainerID)
		},
	}
	return observeInterruptedPostgresWriterFence(ctx, input, effects)
}

func matchesInterruptedPostgresWriterFenceStep(
	pair postgresReplicationPair,
	input PostgresReplicationWriterFenceInterruptionInput,
	step backingchange.Step,
) bool {
	switch step {
	case backingchange.FenceOriginal:
		return len(pair.Cutover.Receipts) == 1 && input.Fence.Intent.Effect == *pair.Cutover.Pending
	case backingchange.VerifyFinalData:
		if len(pair.Cutover.Receipts) != 2 || input.IsolationRevision <= input.Grant.Revision || !input.Grant.Replay {
			return false
		}
		receipt := pair.Cutover.Receipts[1]
		isolation, err := input.Isolation.Reference()
		return err == nil && input.Fence.Intent.Effect == receipt.Effect && isolation == receipt.Proof &&
			receipt.Effect.Target == pair.Source.Generation && receipt.Observed == pair.Source.Generation
	default:
		return false
	}
}

type interruptedPostgresWriterFenceEffects struct {
	inspect  postgresWriterFenceInspect
	identity func(context.Context) (postgres16protocol.ReplicationIdentity, error)
	standby  func(context.Context) error
	census   func(context.Context) (postgresWriterDrainCensusResult, error)
}

func observeInterruptedPostgresWriterFence(ctx context.Context, input PostgresReplicationWriterFenceInterruptionInput,
	effects interruptedPostgresWriterFenceEffects,
) (backingchange.PostgresReplicationWriterFenceRecoveryObservation, error) {
	var zero backingchange.PostgresReplicationWriterFenceRecoveryObservation
	anchor := input.Fence.Probe.Verified
	physical, state, err := classifyInterruptedPostgresWriterFenceTopology(ctx, input, effects.inspect)
	if err != nil {
		return zero, err
	}
	before, err := effects.identity(ctx)
	if err != nil || !meetsPostgresReplicationFloor(before, anchor.SourceFloor) {
		return zero, invalidReplicationProbe()
	}
	if err := effects.standby(ctx); err != nil {
		return zero, err
	}
	census, err := effects.census(ctx)
	if err != nil {
		return zero, err
	}
	after, err := effects.identity(ctx)
	if err != nil || !meetsPostgresReplicationFloor(after, before) {
		return zero, invalidReplicationProbe()
	}
	if err := effects.standby(ctx); err != nil {
		return zero, err
	}
	if err := effects.inspect(ctx, physical); err != nil || ctx.Err() != nil {
		return zero, invalidReplicationProbe()
	}
	observed := backingchange.PostgresReplicationWriterFenceRecoveryObservation{
		FenceRevision:          input.Fence.Intent.FenceRevision,
		GrantRevision:          input.Grant.Revision,
		IsolationRevision:      input.IsolationRevision,
		DrainRevision:          input.DrainRevision,
		State:                  state,
		Source:                 after,
		Backends:               census.Backends,
		NoLocalWriters:         census.NoLocalWriters,
		NoPreparedTransactions: census.NoPreparedTransactions,
		NoLogicalWriters:       census.NoLogicalWriters,
		ObservedAt:             time.Now().UTC(),
	}
	if input.DrainGrant != nil {
		observed.DrainGrantRevision = input.DrainGrant.Revision
	}
	if err := observed.Validate(input.Fence.Probe.Standby.Scope.Attempt, anchor, input.Fence.Intent, input.Grant,
		input.Isolation, input.IsolationRevision, input.DrainGrant, input.Drain, input.DrainRevision); err != nil {
		return zero, err
	}
	return observed, nil
}

func classifyInterruptedPostgresWriterFenceTopology(
	ctx context.Context,
	input PostgresReplicationWriterFenceInterruptionInput,
	inspect postgresWriterFenceInspect,
) (postgresWriterFenceState, backingchange.PostgresReplicationWriterFenceRecoveryState, error) {
	if input.IsolationRevision != 0 {
		state := postgresWriterPrivateRestartDisabled
		return state, backingchange.PostgresReplicationWriterIsolated, inspect(ctx, state)
	}
	if err := inspect(ctx, postgresWriterAttached); err == nil {
		return postgresWriterAttached, backingchange.PostgresReplicationWriterAttached, nil
	}
	if input.Grant.Revision == 0 {
		return 0, "", invalidReplicationProbe()
	}
	if err := inspect(ctx, postgresWriterAttachedRestartDisabled); err == nil {
		return postgresWriterAttachedRestartDisabled, backingchange.PostgresReplicationWriterRestartDisabled, nil
	}
	if err := inspect(ctx, postgresWriterPrivateRestartDisabled); err == nil {
		return postgresWriterPrivateRestartDisabled, backingchange.PostgresReplicationWriterIsolated, nil
	}
	return 0, "", invalidReplicationProbe()
}

func requireInterruptedPostgresRecoveryState(
	ctx context.Context,
	query postgresReplicationQueryRunner,
	id, recovery string,
) error {
	fields, err := replicationFields(ctx, query, id, replicationPrimary, 3)
	if err != nil || fields[1] != recovery {
		return invalidReplicationProbe()
	}
	if _, err := postgres16protocol.ParseServerVersion(fields[0]); err != nil {
		return invalidReplicationProbe()
	}
	return nil
}
