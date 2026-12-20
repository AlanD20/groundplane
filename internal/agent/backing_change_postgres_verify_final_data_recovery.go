package agent

import (
	"context"

	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/infra/docker/composehelper"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

func recordInterruptedPostgresVerifyFinalData(
	ctx context.Context,
	session *backingChangeSession,
	input composehelper.PostgresReplicationWriterFenceInterruptionInput,
	verify *executionplan.PostgresReplicationVerifyFinalDataRecoveryScope,
	wire *agentpb.BackingChangePostgresReplicationBridgeRetirementScope,
) error {
	proof, err := composehelper.VerifyInterruptedPostgresReplicationCutoff(
		ctx, session.rollback, input, verify.CutoffRevision, verify.CutoffEvidence, verify.Cutoff, verify.RecoveryDrain,
	)
	if err != nil {
		return err
	}
	defer clear(proof.Proof)
	if err := input.Fence.ConfirmClaim(ctx, input.Fence.Probe.Standby.Scope.Attempt); err != nil {
		return err
	}
	request, err := executionplan.EncodePostgresReplicationVerifyFinalDataRecoveryRequest(wire, proof)
	if err != nil {
		return err
	}
	reply, err := session.native.requestPostgresBridgeRetirement(ctx, request, input.Actor)
	if err != nil {
		return err
	}
	if reply.VerifyFinalDataRecoveryProof == nil || reply.Revision <= verify.GrantRevision ||
		reply.Evidence != proof.Reference {
		return invalidInterruptedPostgresBridgeRetirement()
	}
	return nil
}

func recordInterruptedPostgresBeforeEnable(
	ctx context.Context,
	session *backingChangeSession,
	input composehelper.PostgresReplicationWriterFenceInterruptionInput,
	scope executionplan.PostgresReplicationBridgeRetirementScope,
	wire *agentpb.BackingChangePostgresReplicationBridgeRetirementScope,
) error {
	verify := scope.WriterFenceRecovery.VerifyFinalData
	before := verify.BeforeEnable
	completed, err := scope.Cutover.Acknowledge(scope.Plan, before.ReplayReceipt)
	if err != nil {
		return err
	}
	input.Fence.Probe.Cutover = completed
	observation, err := composehelper.ObserveCommittedPostgresReplicationReplay(ctx, session.rollback, input,
		verify.CutoffRevision, verify.Cutoff, before.ReplayRevision, before.Replay, verify.RecoveryDrain)
	if err != nil {
		return err
	}
	if err := input.Fence.ConfirmClaim(ctx, scope.Forward); err != nil {
		return err
	}
	request, err := executionplan.EncodePostgresReplicationBeforeEnableRequest(wire, observation)
	if err != nil {
		return err
	}
	reply, err := session.native.requestPostgresBridgeRetirement(ctx, request, input.Actor)
	if err != nil {
		return err
	}
	if reply.BeforeEnable == nil || reply.Revision <= before.ReplayRevision {
		return invalidInterruptedPostgresBridgeRetirement()
	}
	return nil
}
