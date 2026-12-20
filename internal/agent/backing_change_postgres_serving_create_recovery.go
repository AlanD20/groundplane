package agent

import (
	"context"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/infra/docker/composehelper"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

func recoverInterruptedPostgresServingCreate(
	ctx context.Context,
	session *backingChangeSession,
	promotion composehelper.PostgresReplicationPrivatePromotionRecoveryInput,
	scope executionplan.PostgresReplicationBridgeRetirementScope,
	wire *agentpb.BackingChangePostgresReplicationBridgeRetirementScope,
	storage composehelper.PostgresReplicationStandbyStorage,
) error {
	history := scope.WriterFenceRecovery
	shutdown := history.VerifyFinalData.BeforeEnable.Promotion.Shutdown
	create := shutdown.Storage.Create
	if create.Start != nil {
		return recoverInterruptedPostgresServingStart(ctx, session, promotion, scope, wire, storage)
	}
	request := func(ctx context.Context, report executionplan.PostgresReplicationInterruptedCreateReport,
	) (executionplan.PostgresReplicationBridgeRetirementResult, error) {
		var zero executionplan.PostgresReplicationBridgeRetirementResult
		if err := promotion.Fence.Fence.ConfirmClaim(ctx, scope.Forward); err != nil {
			return zero, err
		}
		message, err := executionplan.EncodePostgresReplicationInterruptedCreateRequest(wire, report)
		if err != nil {
			return zero, err
		}
		return session.native.requestPostgresBridgeRetirement(ctx, message, scope.Replacement)
	}

	protected, err := request(ctx, executionplan.PostgresReplicationInterruptedCreateReport{ReadInput: true})
	if err != nil {
		return err
	}
	payload := protected.ServingRuntimeInput
	defer clear(payload.GetRuntimeInput())
	input, err := openInterruptedPostgresServingRuntime(promotion, scope, storage, payload)
	if err != nil {
		return err
	}
	grant := create.Grant
	if grant == nil {
		if err := composehelper.ConfirmInterruptedPostgresReplicationServingCreateReady(ctx, session.rollback, input); err != nil {
			return err
		}
		reply, err := request(ctx, executionplan.PostgresReplicationInterruptedCreateReport{Admit: true})
		if err != nil {
			return err
		}
		grant = reply.ServingRecoveryCreateGrant
		if grant == nil || grant.Replay {
			return invalidInterruptedPostgresBridgeRetirement()
		}
	}
	observed, err := composehelper.CreateInterruptedPostgresReplicationServingCandidate(
		ctx,
		session.rollback,
		input,
		*grant,
	)
	if err != nil {
		return err
	}
	reply, err := request(
		ctx,
		executionplan.PostgresReplicationInterruptedCreateReport{Grant: grant, Observation: &observed},
	)
	if err != nil {
		return err
	}
	if reply.ServingRecoveryCreated == nil || *reply.ServingRecoveryCreated != observed {
		return invalidInterruptedPostgresBridgeRetirement()
	}
	return nil
}

func openInterruptedPostgresServingRuntime(
	promotion composehelper.PostgresReplicationPrivatePromotionRecoveryInput,
	scope executionplan.PostgresReplicationBridgeRetirementScope,
	storage composehelper.PostgresReplicationStandbyStorage,
	payload *agentpb.BackingChangePostgresReplicationServingInput,
) (composehelper.PostgresReplicationServingCreateRecoveryInput, error) {
	var zero composehelper.PostgresReplicationServingCreateRecoveryInput
	history := scope.WriterFenceRecovery
	shutdown := history.VerifyFinalData.BeforeEnable.Promotion.Shutdown
	create, transfer := shutdown.Storage.Create, shutdown.RetainedStorageGrant()
	if payload == nil || transfer == nil {
		return zero, invalidInterruptedPostgresBridgeRetirement()
	}
	input := composehelper.PostgresReplicationServingCreateRecoveryInput{
		Promotion: promotion, Storage: storage, StandbyCreate: history.StandbyCreate, TLS: history.TLS,
		TransferGrant: *transfer, Transferred: create.Storage,
		StorageRevision: create.StorageRevision, RuntimeInput: payload.GetRuntimeInput(),
	}
	if scope.Plan.Mode == backingchange.Managed {
		managed, reference, err := executionplan.OpenManagedEndpointAuthority(scope.Plan, scope.Forward.Executor.HostID,
			payload.GetManagedEndpointAuthority(), payload.GetManagedEndpointInput())
		if err != nil {
			return zero, err
		}
		input.Managed, input.ManagedInput = &managed, reference
	}
	return input, nil
}
