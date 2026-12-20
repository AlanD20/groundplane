package composehelper

import (
	"context"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/runner"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
)

// VerifyInterruptedPostgresReplicationCutoff reopens the durable original
// fence and proves the private standby replayed its accepted WAL boundary.
func VerifyInterruptedPostgresReplicationCutoff(ctx context.Context, commands runner.Runner,
	input PostgresReplicationWriterFenceInterruptionInput, cutoffRevision int64, cutoffReference workexecution.Input,
	cutoff []byte, recoveryDrain *backingchange.PostgresReplicationWriterRecoveryDrainGrant,
) (backingchange.PostgresReplicationVerifyFinalDataRecoveryProof, error) {
	var zero backingchange.PostgresReplicationVerifyFinalDataRecoveryProof
	fence := input.Fence
	pair, err := fence.Probe.open(backingchange.VerifyFinalData)
	attempt := fence.Probe.Standby.Scope.Attempt
	if ctx == nil || commands == nil || err != nil ||
		!matchesInterruptedPostgresWriterFenceStep(pair, input, backingchange.VerifyFinalData) ||
		cutoffRevision <= max(input.IsolationRevision, input.DrainRevision) ||
		cutoffReference.ID != attempt.Input.ID ||
		input.DrainGrant != nil && (!input.DrainGrant.Replay || input.DrainGrant.Revision >= cutoffRevision) {
		return zero, invalidReplicationProbe()
	}
	if recoveryDrain != nil && (!recoveryDrain.Replay || recoveryDrain.Revision >= cutoffRevision ||
		recoveryDrain.ObservationEvidence.ID != attempt.Input.ID ||
		recoveryDrain.Validate(attempt.Executor, input.Actor, recoveryDrain.Preflight) != nil ||
		!validInterruptedPostgresWriterDrainObservation(input, recoveryDrain.Preflight)) {
		return zero, invalidReplicationProbe()
	}
	ctx, cancel := context.WithTimeout(ctx, 40*time.Second)
	defer cancel()
	reobserve := func(ctx context.Context) (backingchange.PostgresReplicationWriterFenceRecoveryObservation, error) {
		return observeInterruptedPostgresReplicationWriterFenceAtStep(
			ctx,
			commands,
			input,
			backingchange.VerifyFinalData,
		)
	}
	confirmDrainExited := func(ctx context.Context) error {
		return confirmInterruptedPostgresWriterDrainQuiescence(
			ctx,
			commands,
			pair.Source.Target.ContainerID,
			input.DrainGrant,
			recoveryDrain,
		)
	}
	query := func(ctx context.Context, id string, kind replicationQuery) ([]byte, error) {
		return runPostgresReplicationQuery(ctx, commands, id, kind)
	}
	proof, err := readInterruptedPostgresReplicationReplay(
		ctx,
		pair,
		cutoffReference,
		cutoff,
		reobserve,
		confirmDrainExited,
		query,
	)
	if err != nil {
		return zero, err
	}
	proof.PriorRevision, proof.PriorEvidence = cutoffRevision, cutoffReference
	return proof, nil
}

func readInterruptedPostgresReplicationReplay(ctx context.Context, pair postgresReplicationPair,
	cutoffReference workexecution.Input, cutoff []byte,
	reobserve func(context.Context) (backingchange.PostgresReplicationWriterFenceRecoveryObservation, error),
	confirmDrainExited func(context.Context) error,
	query postgresReplicationQueryRunner,
) (backingchange.PostgresReplicationVerifyFinalDataRecoveryProof, error) {
	var zero backingchange.PostgresReplicationVerifyFinalDataRecoveryProof
	if len(pair.Cutover.Receipts) != 2 || pair.Cutover.Pending == nil ||
		pair.Cutover.Pending.Step != backingchange.VerifyFinalData {
		return zero, invalidReplicationProbe()
	}
	fence := pair.Cutover.Receipts[1]
	if cutoffReference != fence.FinalCommit || cutoffReference != pair.Cutover.Pending.FinalCommit {
		return zero, invalidReplicationProbe()
	}
	sealed, err := backingchange.OpenPostgresReplicationCutoff(
		pair.Plan,
		fence.Effect,
		fence.Proof,
		cutoffReference,
		cutoff,
		pair.SourceFloor,
	)
	if err != nil {
		return zero, err
	}
	before, err := reobserve(ctx)
	if err != nil || !before.Drained() || !meetsPostgresReplicationFloor(before.Source, sealed.Identity) {
		return zero, invalidReplicationProbe()
	}
	if err := confirmDrainExited(ctx); err != nil {
		return zero, err
	}
	pair.SourceFloor = before.Source
	source, candidate, err := observePostgresReplication(ctx, pair, query, backingchange.VerifyFinalData)
	if err != nil {
		return zero, err
	}
	if err := confirmDrainExited(ctx); err != nil {
		return zero, err
	}
	after, err := reobserve(ctx)
	if err != nil || !sameInterruptedPostgresWriterFence(after, before) ||
		!meetsPostgresReplicationFloor(after.Source, source.Identity) || ctx.Err() != nil {
		return zero, invalidReplicationProbe()
	}
	proof, reference, err := backingchange.VerifyPostgresReplicationReplay(
		pair.Plan,
		pair.Cutover,
		pair.Cutover.Plan.ID,
		cutoff,
		candidate,
	)
	if err != nil {
		return zero, err
	}
	return backingchange.PostgresReplicationVerifyFinalDataRecoveryProof{
		Proof:      proof,
		Reference:  reference,
		ObservedAt: after.ObservedAt,
	}, nil
}
