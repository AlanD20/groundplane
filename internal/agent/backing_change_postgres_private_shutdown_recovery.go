package agent

import (
	"context"

	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/infra/docker/composehelper"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

func recoverInterruptedPostgresPrivateShutdown(
	ctx context.Context,
	session *backingChangeSession,
	input composehelper.PostgresReplicationPrivatePromotionRecoveryInput,
	scope executionplan.PostgresReplicationBridgeRetirementScope,
	wire *agentpb.BackingChangePostgresReplicationBridgeRetirementScope,
	storage composehelper.PostgresReplicationStandbyStorage,
) error {
	history := scope.WriterFenceRecovery
	shutdown := history.VerifyFinalData.BeforeEnable.Promotion.Shutdown
	if shutdown.Storage != nil {
		return recoverInterruptedPostgresStorageTransfer(ctx, session, input, scope, wire, storage)
	}
	request := func(ctx context.Context, report executionplan.PostgresReplicationInterruptedShutdownReport,
	) (executionplan.PostgresReplicationBridgeRetirementResult, error) {
		var zero executionplan.PostgresReplicationBridgeRetirementResult
		if err := input.Fence.Fence.ConfirmClaim(ctx, scope.Forward); err != nil {
			return zero, err
		}
		message, err := executionplan.EncodePostgresReplicationInterruptedShutdownRequest(wire, report)
		if err != nil {
			return zero, err
		}
		return session.native.requestPostgresBridgeRetirement(ctx, message, scope.Replacement)
	}
	grant := shutdown.Grant
	if grant == nil {
		if err := composehelper.ConfirmInterruptedPostgresPrivateShutdownReady(ctx, session.rollback, input, shutdown.Promotion); err != nil {
			return err
		}
		reply, err := request(ctx, executionplan.PostgresReplicationInterruptedShutdownReport{Admit: true})
		if err != nil {
			return err
		}
		grant = reply.PrivateShutdownGrant
		if grant == nil || grant.Replay {
			return invalidInterruptedPostgresBridgeRetirement()
		}
	}
	observed, err := composehelper.ShutdownInterruptedPostgresPrivateStandby(ctx, session.rollback, input,
		storage, history.StandbyCreate, history.TLS, *grant)
	if err != nil {
		return err
	}
	reply, err := request(
		ctx,
		executionplan.PostgresReplicationInterruptedShutdownReport{Grant: grant, Observation: &observed},
	)
	if err != nil {
		return err
	}
	if reply.PrivateShutdownObserved == nil || *reply.PrivateShutdownObserved != observed {
		return invalidInterruptedPostgresBridgeRetirement()
	}
	return nil
}
