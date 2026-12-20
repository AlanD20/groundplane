package agent

import (
	"context"

	"github.com/AlanD20/groundplane/internal/agent/backupruntime"
	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/infra/docker/composehelper"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

func recoverInterruptedPostgresServingStart(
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
	start := create.Start
	request := func(ctx context.Context, report executionplan.PostgresReplicationInterruptedStartReport,
	) (executionplan.PostgresReplicationBridgeRetirementResult, error) {
		var zero executionplan.PostgresReplicationBridgeRetirementResult
		if err := promotion.Fence.Fence.ConfirmClaim(ctx, scope.Forward); err != nil {
			return zero, err
		}
		message, err := executionplan.EncodePostgresReplicationInterruptedStartRequest(wire, report)
		if err != nil {
			return zero, err
		}
		return session.native.requestPostgresBridgeRetirement(ctx, message, scope.Replacement)
	}

	protected, err := request(ctx, executionplan.PostgresReplicationInterruptedStartReport{ReadInput: true})
	if err != nil {
		return err
	}
	payload := protected.ServingRuntimeInput
	defer clear(payload.GetRuntimeInput())
	input, err := openInterruptedPostgresServingRuntime(promotion, scope, storage, payload)
	if err != nil {
		return err
	}
	grant := start.Grant
	if start.OriginalRetirement != nil {
		return recoverInterruptedPostgresReplicationOriginal(ctx, session, scope, input, create, request)
	}
	if start.VerifyServing != nil {
		observed, err := verifyInterruptedPostgresReplicationServing(ctx, session, scope, input, create)
		if err != nil {
			return err
		}
		_, err = request(ctx, executionplan.PostgresReplicationInterruptedStartReport{VerifyServing: &observed})
		return err
	}
	if endpoint := start.ManagedEndpoint; endpoint != nil {
		if grant == nil || !grant.Replay || input.Managed == nil {
			return invalidInterruptedPostgresBridgeRetirement()
		}
		progress, err := executionplan.InterruptedPostgresReplicationEndpointProgress(scope)
		if err != nil {
			return err
		}
		floor := endpoint.ServingFloor
		candidate := executionplan.StartedBackingPostgresCandidate{Prepared: start.Created.Candidate,
			StartedAt: floor.StartedAt, Network: floor.Network, NetworkID: floor.NetworkID,
			EndpointID: floor.EndpointID, Address: floor.Address.String(),
		}
		report, err := backupruntime.ContinueManagedPostgresReplicationSwitch(ctx, session.rollback,
			backupruntime.ManagedEndpointSwitchInput{
				Attempt: scope.Forward, Plan: scope.Plan, Progress: progress, GrantRevision: endpoint.GrantRevision,
				Reviewed: *input.Managed, AuthorityInput: input.ManagedInput, Candidate: candidate,
			},
			backingchange.ManagedEndpointAdmission{Authority: *input.Managed, AuthorityInput: input.ManagedInput,
				Effect: *progress.Pending, GrantRevision: endpoint.GrantRevision, Revision: endpoint.DispatchRevision,
				AdmittedAt: endpoint.AdmittedAt, Replay: true,
			},
			endpoint.ContinuationRevision, endpoint.ExpiresAt,
			func(ctx context.Context) error {
				_, err := composehelper.ObserveInterruptedPostgresReplicationManagedCandidate(
					ctx, session.rollback, input, *create.Grant, *grant, floor,
				)
				return err
			},
		)
		if err != nil {
			return err
		}
		_, err = request(ctx, executionplan.PostgresReplicationInterruptedStartReport{ManagedEndpoint: &report})
		return err
	}
	if endpoint := start.DirectEndpoint; endpoint != nil {
		if grant == nil || !grant.Replay {
			return invalidInterruptedPostgresBridgeRetirement()
		}
		observed, err := composehelper.ObserveInterruptedPostgresReplicationDirectEndpoint(
			ctx, session.rollback, input, *create.Grant, *grant, endpoint.ServingFloor,
		)
		if err != nil {
			return err
		}
		_, err = request(ctx, executionplan.PostgresReplicationInterruptedStartReport{DirectEndpoint: &observed})
		return err
	}
	if start.Started != nil {
		if grant == nil || !grant.Replay {
			return invalidInterruptedPostgresBridgeRetirement()
		}
		fresh, err := composehelper.StartInterruptedPostgresReplicationServingCandidate(
			ctx, session.rollback, input, *create.Grant, *grant,
		)
		if err != nil {
			return err
		}
		_, err = request(
			ctx,
			executionplan.PostgresReplicationInterruptedStartReport{Activate: true, Observation: &fresh},
		)
		return err
	}
	if grant == nil {
		if err := composehelper.ConfirmInterruptedPostgresReplicationServingStartReady(ctx, session.rollback, input, *create.Grant, start.Created); err != nil {
			return err
		}
		reply, err := request(ctx, executionplan.PostgresReplicationInterruptedStartReport{Admit: true})
		if err != nil {
			return err
		}
		grant = reply.ServingRecoveryStartGrant
		if grant == nil || grant.Replay {
			return invalidInterruptedPostgresBridgeRetirement()
		}
	}
	observed, err := composehelper.StartInterruptedPostgresReplicationServingCandidate(
		ctx,
		session.rollback,
		input,
		*create.Grant,
		*grant,
	)
	if err != nil {
		return err
	}
	reply, err := request(
		ctx,
		executionplan.PostgresReplicationInterruptedStartReport{Grant: grant, Observation: &observed},
	)
	if err != nil {
		return err
	}
	if reply.ServingRecoveryStarted == nil || *reply.ServingRecoveryStarted != observed {
		return invalidInterruptedPostgresBridgeRetirement()
	}
	return nil
}
