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

func (owner *InstanceRestoreWork) prepareInterruptedPostgresManagedReplicationEndpointDelivery(ctx context.Context,
	ref native.AttemptRef, revision int64, actor workexecution.Identity, session []keyvalue.Condition, now time.Time,
) (*agentpb.BackingChangePostgresReplicationBridgeRetirementDelivery, error) {
	scope, err := owner.changes.ReadInterruptedPostgresReplicationManagedEndpoint(ctx, ref, revision, actor, now)
	if kind, _ := errs.KindOf(err); kind == errs.KindStateConflict {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	scope, lease, err := owner.changes.AdmitInterruptedPostgresReplicationManagedEndpoint(
		ctx,
		ref,
		revision,
		actor,
		session,
		scope.Endpoint.Activation.ReplayRevision,
		now,
	)
	if kind, _ := errs.KindOf(err); kind == errs.KindStateConflict {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	return encodeInterruptedPostgresManagedReplicationEndpointDelivery(scope, lease)
}

func encodeInterruptedPostgresManagedReplicationEndpointDelivery(
	scope native.InterruptedPostgresReplicationManagedEndpoint,
	lease native.InterruptedManagedEndpointContinuation,
) (*agentpb.BackingChangePostgresReplicationBridgeRetirementDelivery, error) {
	wire := interruptedPostgresServingStartScope(scope.Endpoint.Start, true, true)
	start := wire.WriterFenceRecovery.VerifyFinalData.BeforeEnable.Promotion.Shutdown.Storage.Create.Start
	start.ManagedEndpoint = &executionplan.PostgresReplicationInterruptedManagedEndpointScope{
		ActivationRevision: scope.Endpoint.Activation.ReplayRevision, ServingFloor: scope.Endpoint.Activation.ServingFloor(),
		GrantRevision: scope.GrantRevision, DispatchRevision: scope.DispatchRevision, ContinuationRevision: lease.Revision,
		AdmittedAt: scope.AdmittedAt, ExpiresAt: lease.ExpiresAt,
	}
	return executionplan.EncodePostgresReplicationBridgeRetirementDelivery(wire)
}

func (owner *InstanceRestoreWork) recordInterruptedPostgresManagedReplicationEndpoint(ctx context.Context,
	ref native.AttemptRef, revision int64, actor workexecution.Identity, session []keyvalue.Condition,
	endpoint *executionplan.PostgresReplicationInterruptedManagedEndpointScope,
	request *agentpb.BackingChangePostgresReplicationBridgeRetirementRequest,
	report executionplan.PostgresReplicationInterruptedStartReport, replay bool, now time.Time,
) (*agentpb.BackingChangePostgresReplicationBridgeRetirementReply, error) {
	lease := native.InterruptedManagedEndpointContinuation{
		Revision:  endpoint.ContinuationRevision,
		ExpiresAt: endpoint.ExpiresAt,
	}
	if !replay || report.ReadInput {
		scope, err := owner.changes.ReadInterruptedPostgresReplicationManagedEndpoint(ctx, ref, revision, actor, now)
		if err != nil {
			return nil, err
		}
		delivery, err := encodeInterruptedPostgresManagedReplicationEndpointDelivery(scope, scope.ActiveContinuation)
		if err != nil {
			return nil, err
		}
		if !proto.Equal(delivery.GetScope(), request.GetScope()) || scope.ContinuationActor != actor {
			return nil, errs.New(errs.KindStateConflict, "PostgreSQL interrupted Managed endpoint scope changed")
		}
		if report.ReadInput {
			if err := owner.changes.ConfirmInterruptedPostgresReplicationManagedEndpointDelivery(
				ctx, scope, actor, session, now,
			); err != nil {
				return nil, err
			}
			return owner.readInterruptedManagedReplicationEndpointRuntime(ctx, ref, revision, scope, session, request)
		}
	}
	committed, receipt, err := owner.changes.CommitInterruptedPostgresReplicationManagedEndpoint(
		ctx,
		ref,
		revision,
		actor,
		session,
		endpoint.ActivationRevision,
		lease,
		*report.ManagedEndpoint,
		report.ScopeSHA256,
		now,
	)
	if err != nil {
		return nil, err
	}
	return executionplan.EncodePostgresReplicationBridgeRetirementReply(request,
		executionplan.PostgresReplicationBridgeRetirementResult{Revision: committed, Evidence: receipt.Proof})
}

func (owner *InstanceRestoreWork) readInterruptedManagedReplicationEndpointRuntime(ctx context.Context,
	ref native.AttemptRef, revision int64, scope native.InterruptedPostgresReplicationManagedEndpoint,
	session []keyvalue.Condition, request *agentpb.BackingChangePostgresReplicationBridgeRetirementRequest,
) (*agentpb.BackingChangePostgresReplicationBridgeRetirementReply, error) {
	input, err := owner.changes.ReadInterruptedPostgresReplicationEndpointInput(ctx, ref, revision, scope.Endpoint)
	if err != nil {
		return nil, err
	}
	defer input.Clear()
	guards, err := keyvalue.MergeExactGuards(scope.Conditions, session)
	if err != nil {
		return nil, err
	}
	if err := owner.changes.ConfirmInterruptedPostgresReplicationEndpointInput(ctx, input, guards); err != nil {
		return nil, err
	}
	return encodeInterruptedPostgresServingRuntimeReply(
		request,
		scope.Plan,
		scope.Endpoint.Start.Create.ObservationRevision,
		input,
	)
}
