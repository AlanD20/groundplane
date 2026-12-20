package composehelper

import (
	"context"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/runner"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
)

// ObserveCommittedPostgresReplicationReplay reattests private standby replay
// after VerifyFinalData was accepted. This step has no EnableCandidate grant.
func ObserveCommittedPostgresReplicationReplay(ctx context.Context, commands runner.Runner,
	input PostgresReplicationWriterFenceInterruptionInput, cutoffRevision int64, cutoff []byte,
	replayRevision int64, replay []byte, recoveryDrain *backingchange.PostgresReplicationWriterRecoveryDrainGrant,
) (backingchange.PostgresReplicationPrePromotionObservation, error) {
	if ctx == nil || commands == nil {
		return backingchange.PostgresReplicationPrePromotionObservation{}, invalidReplicationProbe()
	}
	return readCommittedPostgresReplicationReplay(
		input.Fence.Probe,
		cutoffRevision,
		cutoff,
		replayRevision,
		replay,
		func(historical backingchange.Cutover, cutoffReference workexecution.Input) (backingchange.PostgresReplicationVerifyFinalDataRecoveryProof, error) {
			input.Fence.Probe.Cutover = historical
			return VerifyInterruptedPostgresReplicationCutoff(
				ctx,
				commands,
				input,
				cutoffRevision,
				cutoffReference,
				cutoff,
				recoveryDrain,
			)
		},
	)
}

func readCommittedPostgresReplicationReplay(
	probe PostgresReplicationCutoverProbe,
	cutoffRevision int64,
	cutoff []byte,
	replayRevision int64,
	replay []byte,
	observe func(backingchange.Cutover, workexecution.Input) (backingchange.PostgresReplicationVerifyFinalDataRecoveryProof, error),
) (backingchange.PostgresReplicationPrePromotionObservation, error) {
	var zero backingchange.PostgresReplicationPrePromotionObservation
	plan, committed := probe.Standby.Scope.Plan, probe.Cutover
	if len(committed.Receipts) != 3 || committed.Pending != nil || cutoffRevision <= 0 ||
		replayRevision <= cutoffRevision || committed.Validate(plan) != nil {
		return zero, invalidReplicationProbe()
	}
	fence, accepted := committed.Receipts[1], committed.Receipts[2]
	sealed, err := backingchange.OpenPostgresReplicationCutoff(
		plan, fence.Effect, fence.Proof, fence.FinalCommit, cutoff, probe.Verified.SourceFloor,
	)
	if err != nil {
		return zero, err
	}
	historical := backingchange.Cutover{
		Plan:     committed.Plan,
		Receipts: committed.Receipts[:2:2],
		Pending:  &accepted.Effect,
	}
	saved, err := backingchange.OpenPostgresReplicationReplayCandidate(plan, historical, accepted.Proof, replay, cutoff)
	if err != nil {
		return zero, err
	}
	fresh, err := observe(historical, fence.FinalCommit)
	if err != nil {
		return zero, err
	}
	if fresh.PriorRevision != cutoffRevision || fresh.PriorEvidence != fence.FinalCommit {
		return zero, invalidReplicationProbe()
	}
	candidate, err := backingchange.OpenPostgresReplicationReplayCandidate(
		plan,
		historical,
		fresh.Reference,
		fresh.Proof,
		cutoff,
	)
	if err != nil {
		return zero, err
	}
	readback := backingchange.PostgresReplicationPrePromotionObservation{
		PriorRevision: replayRevision, PriorEvidence: accepted.Proof, Replay: candidate.Replay, ObservedAt: fresh.ObservedAt,
	}
	if readback.Validate(replayRevision, accepted.Proof, sealed.Identity) != nil ||
		!readback.ContinuesReplay(saved.Replay) {
		return zero, invalidReplicationProbe()
	}
	return readback, nil
}
