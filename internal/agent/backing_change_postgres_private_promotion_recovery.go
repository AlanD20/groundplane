package agent

import (
	"context"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/infra/docker/composehelper"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

func recoverInterruptedPostgresPrivatePromotion(
	ctx context.Context,
	session *backingChangeSession,
	fence composehelper.PostgresReplicationWriterFenceInterruptionInput,
	scope executionplan.PostgresReplicationBridgeRetirementScope,
	wire *agentpb.BackingChangePostgresReplicationBridgeRetirementScope,
	storage composehelper.PostgresReplicationStandbyStorage,
	confirmPromoted func(context.Context, composehelper.PostgresReplicationStandbyInput, backingchange.PostgresReplicationStandbyPlacement) error,
) error {
	verify := scope.WriterFenceRecovery.VerifyFinalData
	before := verify.BeforeEnable
	promotion := before.Promotion
	completed, err := scope.Cutover.Acknowledge(scope.Plan, before.ReplayReceipt)
	if err != nil {
		return err
	}
	fence.Fence.Probe.Cutover, err = completed.Begin(scope.Plan)
	if err != nil {
		return err
	}
	input := composehelper.PostgresReplicationPrivatePromotionRecoveryInput{
		Fence: fence, Intent: promotion.Intent, Cutoff: verify.Cutoff, Replay: before.Replay,
		BeforeEnable: promotion.Readback, RecoveryDrain: verify.RecoveryDrain, ConfirmPromoted: confirmPromoted,
	}
	if promotion.Shutdown != nil {
		return recoverInterruptedPostgresPrivateShutdown(ctx, session, input, scope, wire, storage)
	}
	request := func(ctx context.Context, report executionplan.PostgresReplicationInterruptedPromotionReport,
	) (executionplan.PostgresReplicationBridgeRetirementResult, error) {
		var zero executionplan.PostgresReplicationBridgeRetirementResult
		if err := fence.Fence.ConfirmClaim(ctx, scope.Forward); err != nil {
			return zero, err
		}
		message, err := executionplan.EncodePostgresReplicationInterruptedPromotionRequest(wire, report)
		if err != nil {
			return zero, err
		}
		return session.native.requestPostgresBridgeRetirement(ctx, message, scope.Replacement)
	}
	grant := promotion.Grant
	var observed backingchange.PostgresReplicationPrivatePromotionObservation
	if grant == nil {
		observed, err = composehelper.PromoteInterruptedPostgresPrivateStandby(ctx, session.rollback, input,
			func(ctx context.Context, preflight backingchange.PostgresReplicationPrivatePromotionPreflight,
			) (backingchange.PostgresReplicationPrivatePromotionGrant, error) {
				reply, err := request(
					ctx,
					executionplan.PostgresReplicationInterruptedPromotionReport{Preflight: &preflight},
				)
				if err != nil {
					return backingchange.PostgresReplicationPrivatePromotionGrant{}, err
				}
				if reply.PrivatePromotionGrant == nil {
					return backingchange.PostgresReplicationPrivatePromotionGrant{}, invalidInterruptedPostgresBridgeRetirement()
				}
				grant = reply.PrivatePromotionGrant
				return *grant, nil
			})
	} else {
		observed, err = composehelper.ObserveInterruptedPostgresPrivatePromotion(ctx, session.rollback, input, *grant)
	}
	if err != nil {
		return err
	}
	reply, err := request(
		ctx,
		executionplan.PostgresReplicationInterruptedPromotionReport{Grant: grant, Observation: &observed},
	)
	if err != nil {
		return err
	}
	if reply.PrivatePromotionObserved == nil || *reply.PrivatePromotionObserved != observed {
		return invalidInterruptedPostgresBridgeRetirement()
	}
	return nil
}
