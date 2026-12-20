package backingservices

import (
	"context"
	"time"

	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	native "github.com/AlanD20/groundplane/internal/infra/etcd/backingchange"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

func (owner *InstanceRestoreWork) prepareInterruptedPostgresReplicationOriginalRetirementDelivery(ctx context.Context,
	ref native.AttemptRef, revision int64, actor workexecution.Identity, session []keyvalue.Condition, now time.Time,
) (*agentpb.BackingChangePostgresReplicationBridgeRetirementDelivery, error) {
	scope, err := owner.changes.ReadInterruptedPostgresReplicationOriginalRetirement(ctx, ref, revision, actor, now)
	if kind, _ := errs.KindOf(err); kind == errs.KindStateConflict {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	if scope.Grant != nil && now.Before(scope.Grant.ExpiresAt) {
		return nil, nil
	}
	endpoint, err := owner.changes.ReadInterruptedPostgresReplicationRetirementEndpoint(ctx, ref, revision, actor, now)
	if err != nil {
		return nil, err
	}
	if err := owner.changes.ConfirmInterruptedPostgresReplicationOriginalRetirementDelivery(ctx, scope, session, endpoint.Conditions); err != nil {
		return nil, err
	}
	return encodeInterruptedPostgresReplicationOriginalRetirementDelivery(endpoint, scope)
}

func encodeInterruptedPostgresReplicationOriginalRetirementDelivery(
	endpoint native.InterruptedPostgresReplicationServingEndpoint,
	scope native.InterruptedPostgresReplicationOriginalRetirement,
) (*agentpb.BackingChangePostgresReplicationBridgeRetirementDelivery, error) {
	return executionplan.EncodePostgresReplicationBridgeRetirementDelivery(
		interruptedPostgresRetirementWire(endpoint, scope, nil),
	)
}

func interruptedPostgresRetirementWire(endpoint native.InterruptedPostgresReplicationServingEndpoint,
	scope native.InterruptedPostgresReplicationOriginalRetirement,
	restart *executionplan.PostgresReplicationInterruptedReplacementRestartScope,
) executionplan.PostgresReplicationBridgeRetirementScope {
	wire := interruptedPostgresServingStartScope(endpoint.Endpoint.Start, true, true)
	start := wire.WriterFenceRecovery.VerifyFinalData.BeforeEnable.Promotion.Shutdown.Storage.Create.Start
	start.OriginalRetirement = &executionplan.PostgresReplicationInterruptedOriginalRetirementScope{
		Switch: endpoint.Switch, SwitchRevision: endpoint.SwitchRevision, ServingFloor: endpoint.Floor,
		Serving: scope.ServingReceipt, ServingRevision: scope.Basis.ServingRevision, Basis: scope.Basis, Grant: scope.Grant,
		Restart: restart,
	}
	return wire
}

func (owner *InstanceRestoreWork) recordInterruptedPostgresReplicationOriginalRetirement(ctx context.Context,
	ref native.AttemptRef, revision int64, actor workexecution.Identity, session []keyvalue.Condition,
	stage *executionplan.PostgresReplicationInterruptedOriginalRetirementScope,
	request *agentpb.BackingChangePostgresReplicationBridgeRetirementRequest,
	report executionplan.PostgresReplicationInterruptedStartReport, now time.Time,
) (*agentpb.BackingChangePostgresReplicationBridgeRetirementReply, error) {
	if report.OriginalRetired != nil {
		committed, proof, err := owner.changes.CommitInterruptedPostgresReplicationOriginalRetired(
			ctx, ref, revision, actor, session, *report.RetirementGrant,
			*report.OriginalRetired, report.ScopeSHA256, now,
		)
		if err != nil {
			return nil, err
		}
		return executionplan.EncodePostgresReplicationBridgeRetirementReply(request,
			executionplan.PostgresReplicationBridgeRetirementResult{
				Revision: committed, Evidence: proof, ServingRecoveryOriginalRetired: report.OriginalRetired,
			})
	}
	scope, err := owner.changes.ReadInterruptedPostgresReplicationOriginalRetirement(ctx, ref, revision, actor, now)
	if err != nil {
		return nil, err
	}
	endpoint, err := owner.changes.ReadInterruptedPostgresReplicationRetirementEndpoint(ctx, ref, revision, actor, now)
	if err != nil {
		return nil, err
	}
	expected := scope
	if report.AdmitRetirement {
		expected.Grant = nil
	}
	delivery, err := encodeInterruptedPostgresReplicationOriginalRetirementDelivery(endpoint, expected)
	if err != nil {
		return nil, err
	}
	if !proto.Equal(delivery.GetScope(), request.GetScope()) {
		return nil, errs.New(errs.KindStateConflict, "PostgreSQL interrupted original retirement scope changed")
	}
	if report.AdmitRetirement {
		guards, err := keyvalue.MergeExactGuards(endpoint.Conditions, session)
		if err != nil {
			return nil, err
		}
		admitted, err := owner.changes.AdmitInterruptedPostgresReplicationOriginalRetirement(
			ctx, ref, revision, actor, guards, stage.ServingRevision, report.ScopeSHA256, now,
		)
		if err != nil {
			return nil, err
		}
		return executionplan.EncodePostgresReplicationBridgeRetirementReply(request,
			executionplan.PostgresReplicationBridgeRetirementResult{
				Revision: admitted.Grant.Revision, ServingRecoveryOriginalRetirementGrant: admitted.Grant,
			})
	}
	return owner.readInterruptedPostgresReplicationCommittedRuntime(
		ctx,
		ref,
		revision,
		endpoint,
		session,
		scope.Conditions,
		request,
	)
}

func (owner *InstanceRestoreWork) readInterruptedPostgresReplicationCommittedRuntime(ctx context.Context,
	ref native.AttemptRef, revision int64, endpoint native.InterruptedPostgresReplicationServingEndpoint,
	session, phase []keyvalue.Condition,
	request *agentpb.BackingChangePostgresReplicationBridgeRetirementRequest,
) (*agentpb.BackingChangePostgresReplicationBridgeRetirementReply, error) {
	input, err := owner.changes.ReadInterruptedPostgresReplicationEndpointInput(ctx, ref, revision, endpoint.Endpoint)
	if err != nil {
		return nil, err
	}
	defer input.Clear()
	if err := owner.changes.ConfirmInterruptedPostgresReplicationEndpointInput(ctx, input, session,
		endpoint.Conditions, phase); err != nil {
		return nil, err
	}
	return encodeInterruptedPostgresServingRuntimeReply(
		request,
		endpoint.Endpoint.Start.Create.Storage.Shutdown.Promotion.WriterFence.Plan,
		endpoint.Endpoint.Start.Create.ObservationRevision,
		input,
	)
}
