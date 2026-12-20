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

func (owner *InstanceRestoreWork) prepareInterruptedPostgresDirectEndpointDelivery(ctx context.Context,
	ref native.AttemptRef, revision int64, actor workexecution.Identity, session []keyvalue.Condition, now time.Time,
) (*agentpb.BackingChangePostgresReplicationBridgeRetirementDelivery, error) {
	scope, err := owner.changes.ReadInterruptedPostgresReplicationDirectEndpoint(ctx, ref, revision, actor, now)
	if kind, _ := errs.KindOf(err); kind == errs.KindStateConflict {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	if err := owner.changes.ConfirmInterruptedPostgresReplicationEndpointDelivery(ctx, scope, session); err != nil {
		return nil, err
	}
	return encodeInterruptedPostgresDirectEndpointDelivery(scope)
}

func encodeInterruptedPostgresDirectEndpointDelivery(scope native.InterruptedPostgresReplicationEndpoint,
) (*agentpb.BackingChangePostgresReplicationBridgeRetirementDelivery, error) {
	wire := interruptedPostgresServingStartScope(scope.Start, true, true)
	start := wire.WriterFenceRecovery.VerifyFinalData.BeforeEnable.Promotion.Shutdown.Storage.Create.Start
	start.DirectEndpoint = &executionplan.PostgresReplicationInterruptedDirectEndpointScope{
		ActivationRevision: scope.Activation.ReplayRevision, ServingFloor: scope.Activation.ServingFloor(),
	}
	return executionplan.EncodePostgresReplicationBridgeRetirementDelivery(wire)
}

func (owner *InstanceRestoreWork) recordInterruptedPostgresDirectEndpoint(ctx context.Context,
	ref native.AttemptRef, revision int64, actor workexecution.Identity, session []keyvalue.Condition,
	endpoint *executionplan.PostgresReplicationInterruptedDirectEndpointScope,
	request *agentpb.BackingChangePostgresReplicationBridgeRetirementRequest,
	report executionplan.PostgresReplicationInterruptedStartReport, replay bool, now time.Time,
) (*agentpb.BackingChangePostgresReplicationBridgeRetirementReply, error) {
	if !replay || report.ReadInput {
		scope, err := owner.changes.ReadInterruptedPostgresReplicationDirectEndpoint(ctx, ref, revision, actor, now)
		if err != nil {
			return nil, err
		}
		delivery, err := encodeInterruptedPostgresDirectEndpointDelivery(scope)
		if err != nil {
			return nil, err
		}
		if !proto.Equal(delivery.GetScope(), request.GetScope()) {
			return nil, errs.New(errs.KindStateConflict, "PostgreSQL interrupted Direct endpoint scope changed")
		}
		if report.ReadInput {
			input, err := owner.changes.ReadInterruptedPostgresReplicationEndpointInput(ctx, ref, revision, scope)
			if err != nil {
				return nil, err
			}
			defer input.Clear()
			if err := owner.changes.ConfirmInterruptedPostgresReplicationEndpointInput(ctx, input, session); err != nil {
				return nil, err
			}
			return encodeInterruptedPostgresServingRuntimeReply(
				request,
				scope.Start.Create.Storage.Shutdown.Promotion.WriterFence.Plan,
				scope.Start.Create.ObservationRevision,
				input,
			)
		}
	}
	committed, receipt, err := owner.changes.CommitInterruptedPostgresReplicationDirectEndpoint(ctx, ref, revision,
		actor, session, endpoint.ActivationRevision, *report.DirectEndpoint, report.ScopeSHA256, now)
	if err != nil {
		return nil, err
	}
	return executionplan.EncodePostgresReplicationBridgeRetirementReply(request,
		executionplan.PostgresReplicationBridgeRetirementResult{Revision: committed, Evidence: receipt.Proof})
}
