package composehelper

import (
	"context"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/postgres16protocol"
	"github.com/AlanD20/groundplane/internal/common/runner"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/docker/backingfence"
	"github.com/AlanD20/groundplane/pkg/errs"
)

type PostgresReplicationPrivatePromotionRecoveryInput struct {
	Fence           PostgresReplicationWriterFenceInterruptionInput
	Intent          backingchange.PostgresReplicationPrivatePromotionIntent
	Cutoff          []byte
	Replay          []byte
	BeforeEnable    *backingchange.PostgresReplicationPrePromotionObservation
	RecoveryDrain   *backingchange.PostgresReplicationWriterRecoveryDrainGrant
	ConfirmPromoted func(context.Context, PostgresReplicationStandbyInput, backingchange.PostgresReplicationStandbyPlacement) error
}

// PromoteInterruptedPostgresPrivateStandby requests only the first promotion
// grant. An already admitted grant must take the observation path.
func PromoteInterruptedPostgresPrivateStandby(ctx context.Context, commands runner.Runner,
	input PostgresReplicationPrivatePromotionRecoveryInput, admit AdmitPostgresReplicationPrivatePromotion,
) (backingchange.PostgresReplicationPrivatePromotionObservation, error) {
	var zero backingchange.PostgresReplicationPrivatePromotionObservation
	if admit == nil {
		return zero, invalidReplicationProbe()
	}
	return withInterruptedPostgresPrivatePromotion(
		ctx,
		commands,
		input,
		func(ctx context.Context, effects postgresPrivatePromotionEffects) (
			backingchange.PostgresReplicationPrivatePromotionObservation, error,
		) {
			return promotePostgresPrivateStandby(ctx, input.Intent, effects, admit)
		},
	)
}

// ObserveInterruptedPostgresPrivatePromotion reads the exact new timeline for
// an expired physical grant. A delayed signal cannot justify another grant.
func ObserveInterruptedPostgresPrivatePromotion(
	ctx context.Context,
	commands runner.Runner,
	input PostgresReplicationPrivatePromotionRecoveryInput,
	expired backingchange.PostgresReplicationPrivatePromotionGrant,
) (backingchange.PostgresReplicationPrivatePromotionObservation, error) {
	if !expired.Replay || !validPostgresPrivatePromotionGrant(expired, input.Intent) ||
		time.Now().Before(expired.ExpiresAt) {
		return backingchange.PostgresReplicationPrivatePromotionObservation{}, invalidReplicationProbe()
	}
	return withInterruptedPostgresPrivatePromotion(
		ctx,
		commands,
		input,
		func(ctx context.Context, effects postgresPrivatePromotionEffects) (
			backingchange.PostgresReplicationPrivatePromotionObservation, error,
		) {
			return readPostgresPrivatePromotion(ctx, effects, expired)
		},
	)
}

func withInterruptedPostgresPrivatePromotion(
	ctx context.Context,
	commands runner.Runner,
	input PostgresReplicationPrivatePromotionRecoveryInput,
	run func(context.Context, postgresPrivatePromotionEffects) (backingchange.PostgresReplicationPrivatePromotionObservation, error),
) (observation backingchange.PostgresReplicationPrivatePromotionObservation, resultErr error) {
	var zero backingchange.PostgresReplicationPrivatePromotionObservation
	history := input.Fence
	fence := history.Fence
	attempt, actor := fence.Probe.Standby.Scope.Attempt, history.Actor
	ordinary := PostgresReplicationPrivatePromotion{Fence: fence, Isolation: history.Isolation,
		Intent: input.Intent, Cutoff: input.Cutoff, ConfirmPromoted: input.ConfirmPromoted}
	pair, err := ordinary.open()
	if ctx == nil || commands == nil || err != nil || fence.ConfirmClaim == nil ||
		!validInterruptedPostgresPrivatePromotionHistory(input, attempt, actor) {
		return zero, invalidReplicationProbe()
	}
	replay, err := interruptedPostgresPrivatePromotionReplayFloor(input, pair, attempt.Deadline)
	if err != nil {
		return zero, err
	}
	ctx, cancel := context.WithTimeout(ctx, 40*time.Second)
	defer cancel()
	executor, err := backingfence.New(fence.Probe.Standby.Scope.VolumeRoot)
	if err != nil {
		return zero, err
	}
	defer func() {
		if err := executor.Close(); err != nil {
			observation = zero
			resultErr = errs.WrapJoined(errs.KindRequestFailed, resultErr, err)
		}
	}()
	observation, err = run(ctx, interruptedPostgresPrivatePromotionEffects(commands, input, pair, replay, executor))
	if err != nil {
		return zero, err
	}
	fork, forkErr := postgres16protocol.ParseWALLSN(observation.ForkLSN)
	minimum, minimumErr := postgres16protocol.ParseWALLSN(replay.ReplayLSN)
	if forkErr != nil || minimumErr != nil || fork < minimum {
		return zero, invalidReplicationProbe()
	}
	return observation, nil
}

func interruptedPostgresPrivatePromotionReplayFloor(input PostgresReplicationPrivatePromotionRecoveryInput,
	pair postgresReplicationPair, originalDeadline time.Time,
) (postgres16protocol.PhysicalReplay, error) {
	var zero postgres16protocol.PhysicalReplay
	accepted := pair.Cutover.Receipts[2]
	historical := backingchange.Cutover{
		Plan:     pair.Cutover.Plan,
		Receipts: pair.Cutover.Receipts[:2:2],
		Pending:  &accepted.Effect,
	}
	saved, err := backingchange.OpenPostgresReplicationReplayCandidate(
		pair.Plan,
		historical,
		accepted.Proof,
		input.Replay,
		input.Cutoff,
	)
	if err != nil {
		return zero, err
	}
	if input.BeforeEnable == nil {
		return saved.Replay, nil
	}
	intent := input.Intent
	before := *input.BeforeEnable
	if before.ObservedAt.Before(originalDeadline) ||
		before.Validate(intent.ReplayRevision, intent.ReplayEvidence, intent.Source) != nil ||
		!before.ContinuesReplay(saved.Replay) {
		return zero, invalidReplicationProbe()
	}
	return before.Replay, nil
}

func validInterruptedPostgresPrivatePromotionHistory(input PostgresReplicationPrivatePromotionRecoveryInput,
	attempt workexecution.Attempt, actor workexecution.Identity,
) bool {
	history := input.Fence
	if attempt.Validate() != nil || attempt.StartedAt == nil || attempt.FinishedAt != nil ||
		attempt.Direction != workexecution.Forward ||
		attempt.Executor.Executor != workexecution.Agent ||
		actor.Validate() != nil ||
		actor.Executor != workexecution.Agent ||
		actor.HostID != attempt.Executor.HostID ||
		actor.Generation <= attempt.Executor.Generation ||
		time.Now().Before(attempt.Deadline) ||
		!history.Grant.Replay ||
		history.IsolationRevision <= history.Grant.Revision ||
		history.IsolationRevision >= input.Intent.CutoffRevision ||
		history.DrainRevision >= input.Intent.CutoffRevision ||
		history.DrainGrant != nil &&
			(!history.DrainGrant.Replay || history.DrainGrant.Revision >= input.Intent.CutoffRevision) {
		return false
	}
	grant := input.RecoveryDrain
	return grant == nil ||
		grant.Replay && grant.Revision < input.Intent.CutoffRevision && grant.ObservationEvidence.ID == attempt.Input.ID &&
			grant.Validate(attempt.Executor, actor, grant.Preflight) == nil &&
			validInterruptedPostgresWriterDrainObservation(history, grant.Preflight)
}

func interruptedPostgresPrivatePromotionEffects(
	commands runner.Runner,
	input PostgresReplicationPrivatePromotionRecoveryInput,
	pair postgresReplicationPair,
	replayFloor postgres16protocol.PhysicalReplay,
	executor *backingfence.Executor,
) postgresPrivatePromotionEffects {
	fence := input.Fence.Fence
	id := pair.Candidate.Target.ContainerID
	floor := input.Intent.Source
	query := func(ctx context.Context, id string, kind replicationQuery) ([]byte, error) {
		return runPostgresReplicationQuery(ctx, commands, id, kind)
	}
	attest := func(ctx context.Context, custody PostgresReplicationWriterFence) error {
		if err := custody.inspectState(ctx, commands, pair, executor, postgresWriterPrivateRestartDisabled, nil); err != nil {
			return err
		}
		current, err := inspectInterruptedPromotionOriginal(
			ctx,
			commands,
			input,
			pair.Source.Target.ContainerID,
			query,
			floor,
		)
		if err != nil {
			return err
		}
		floor = current
		return custody.ConfirmClaim(ctx, custody.Probe.Standby.Scope.Attempt)
	}
	return postgresPrivatePromotionEffects{
		replay: func(ctx context.Context) (postgres16protocol.PhysicalReplay, error) {
			var zero postgres16protocol.PhysicalReplay
			if err := attest(ctx, fence); err != nil {
				return zero, err
			}
			proof, err := readPrivatePostgresStandbyProof(ctx, query, pair, input.Intent.Source)
			if err != nil {
				return zero, err
			}
			current := backingchange.PostgresReplicationPrePromotionObservation{Replay: proof}
			if !current.ContinuesReplay(replayFloor) {
				return zero, invalidReplicationProbe()
			}
			return proof, attest(ctx, fence)
		},
		inspect: func(ctx context.Context) (postgresPrivatePromotionState, error) {
			if err := fence.ConfirmClaim(ctx, fence.Probe.Standby.Scope.Attempt); err != nil {
				return postgresPrivatePromotionState{}, err
			}
			return readPostgresPrivatePromotionState(ctx, commands, id)
		},
		finish: func(ctx context.Context) (postgres16protocol.ReplicationIdentity, uint32, string, error) {
			promoted := fence
			promoted.Probe.ConfirmStandby = input.ConfirmPromoted
			return readPostgresPromotedIdentity(ctx, commands, query, id, func() error { return attest(ctx, promoted) })
		},
		dispatch: func(ctx context.Context, grant backingchange.PostgresReplicationPrivatePromotionGrant) {
			if fence.ConfirmClaim(ctx, fence.Probe.Standby.Scope.Attempt) == nil {
				dispatchPostgresPrivatePromotion(ctx, commands, id, grant)
			}
		},
	}
}

func inspectInterruptedPromotionOriginal(ctx context.Context, commands runner.Runner,
	input PostgresReplicationPrivatePromotionRecoveryInput, id string, query postgresReplicationQueryRunner,
	floor postgres16protocol.ReplicationIdentity,
) (postgres16protocol.ReplicationIdentity, error) {
	var zero postgres16protocol.ReplicationIdentity
	if err := requireInterruptedPostgresRecoveryState(ctx, query, id, "f"); err != nil {
		return zero, err
	}
	observed, err := replicationIdentity(ctx, query, id)
	if err != nil || !meetsPostgresReplicationFloor(observed, floor) {
		return zero, invalidReplicationProbe()
	}
	census, err := readInterruptedPostgresWriterFenceCensus(ctx, commands, id)
	if err != nil {
		return zero, err
	}
	history := input.Fence
	if err := confirmInterruptedPostgresWriterDrainQuiescence(ctx, commands, id, history.DrainGrant, input.RecoveryDrain); err != nil {
		return zero, err
	}
	proof := backingchange.PostgresReplicationWriterFenceRecoveryObservation{
		FenceRevision: history.Fence.Intent.FenceRevision, GrantRevision: history.Grant.Revision,
		IsolationRevision: history.IsolationRevision, DrainRevision: history.DrainRevision,
		State: backingchange.PostgresReplicationWriterIsolated, Source: observed, Backends: census.Backends,
		NoLocalWriters: census.NoLocalWriters, NoPreparedTransactions: census.NoPreparedTransactions,
		NoLogicalWriters: census.NoLogicalWriters, ObservedAt: time.Now().UTC(),
	}
	if history.DrainGrant != nil {
		proof.DrainGrantRevision = history.DrainGrant.Revision
	}
	if !proof.Drained() || !validInterruptedPostgresWriterDrainObservation(history, proof) {
		return zero, invalidReplicationProbe()
	}
	return observed, nil
}
