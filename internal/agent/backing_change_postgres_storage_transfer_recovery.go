package agent

import (
	"context"

	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/infra/docker/composehelper"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

func recoverInterruptedPostgresStorageTransfer(
	ctx context.Context,
	session *backingChangeSession,
	input composehelper.PostgresReplicationPrivatePromotionRecoveryInput,
	scope executionplan.PostgresReplicationBridgeRetirementScope,
	wire *agentpb.BackingChangePostgresReplicationBridgeRetirementScope,
	storage composehelper.PostgresReplicationStandbyStorage,
) error {
	history := scope.WriterFenceRecovery
	shutdown := history.VerifyFinalData.BeforeEnable.Promotion.Shutdown
	if shutdown.Storage.Create != nil {
		return recoverInterruptedPostgresServingCreate(ctx, session, input, scope, wire, storage)
	}
	request := func(ctx context.Context, report executionplan.PostgresReplicationInterruptedStorageReport,
	) (executionplan.PostgresReplicationBridgeRetirementResult, error) {
		var zero executionplan.PostgresReplicationBridgeRetirementResult
		if err := input.Fence.Fence.ConfirmClaim(ctx, scope.Forward); err != nil {
			return zero, err
		}
		message, err := executionplan.EncodePostgresReplicationInterruptedStorageRequest(wire, report)
		if err != nil {
			return zero, err
		}
		return session.native.requestPostgresBridgeRetirement(ctx, message, scope.Replacement)
	}
	grant := shutdown.RetainedStorageGrant()
	if grant == nil {
		if err := composehelper.ConfirmInterruptedPostgresStorageTransferReady(ctx, session.rollback, input, storage, history.StandbyCreate, history.TLS, *shutdown.Grant, shutdown.Storage.Shutdown); err != nil {
			return err
		}
		reply, err := request(ctx, executionplan.PostgresReplicationInterruptedStorageReport{Admit: true})
		if err != nil {
			return err
		}
		grant = reply.StorageTransferGrant
		if grant == nil || grant.Replay {
			return invalidInterruptedPostgresBridgeRetirement()
		}
	}
	observed, err := composehelper.TransferInterruptedPostgresPrivateStandbyStorage(ctx, session.rollback, input,
		storage, history.StandbyCreate, history.TLS, *grant)
	if err != nil {
		return err
	}
	reply, err := request(
		ctx,
		executionplan.PostgresReplicationInterruptedStorageReport{Grant: grant, Observation: &observed},
	)
	if err != nil {
		return err
	}
	if reply.StorageTransferObserved == nil || *reply.StorageTransferObserved != observed {
		return invalidInterruptedPostgresBridgeRetirement()
	}
	return nil
}
