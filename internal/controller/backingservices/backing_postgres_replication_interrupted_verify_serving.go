package backingservices

import (
	"context"
	"time"

	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/postgrescandidateaccess"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	native "github.com/AlanD20/groundplane/internal/infra/etcd/backingchange"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

func (owner *InstanceRestoreWork) prepareInterruptedPostgresReplicationVerifyServingDelivery(ctx context.Context,
	ref native.AttemptRef, revision int64, actor workexecution.Identity, session []keyvalue.Condition, now time.Time,
) (*agentpb.BackingChangePostgresReplicationBridgeRetirementDelivery, error) {
	endpoint, err := owner.changes.ReadInterruptedPostgresReplicationServingEndpoint(ctx, ref, revision, actor, now)
	if kind, _ := errs.KindOf(err); kind == errs.KindStateConflict {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	scope, err := owner.changes.AdmitInterruptedPostgresReplicationVerifyServing(
		ctx, ref, revision, actor, session, endpoint.SwitchRevision, now,
	)
	if err != nil {
		return nil, err
	}
	return encodeInterruptedPostgresReplicationVerifyServingDelivery(scope)
}

func encodeInterruptedPostgresReplicationVerifyServingDelivery(scope native.InterruptedPostgresReplicationVerifyServing,
) (*agentpb.BackingChangePostgresReplicationBridgeRetirementDelivery, error) {
	endpoint := scope.Endpoint
	wire := interruptedPostgresServingStartScope(endpoint.Endpoint.Start, true, true)
	start := wire.WriterFenceRecovery.VerifyFinalData.BeforeEnable.Promotion.Shutdown.Storage.Create.Start
	start.VerifyServing = &executionplan.PostgresReplicationInterruptedVerifyServingScope{
		Switch: endpoint.Switch, SwitchRevision: endpoint.SwitchRevision, ServingFloor: endpoint.Floor,
		GrantRevision: scope.GrantRevision, GrantRecordedAt: scope.GrantRecordedAt,
		AuthorizationRevision: scope.Replacement.AuthorizationRevision, ExpiresAt: scope.Replacement.ExpiresAt,
		AccessProbeRequired: scope.AccessProbeRequired,
	}
	return executionplan.EncodePostgresReplicationBridgeRetirementDelivery(wire)
}

func (owner *InstanceRestoreWork) recordInterruptedPostgresReplicationVerifyServing(ctx context.Context,
	ref native.AttemptRef, revision int64, actor workexecution.Identity, session []keyvalue.Condition,
	stage *executionplan.PostgresReplicationInterruptedVerifyServingScope,
	request *agentpb.BackingChangePostgresReplicationBridgeRetirementRequest,
	report executionplan.PostgresReplicationInterruptedStartReport, replay bool, now time.Time,
) (*agentpb.BackingChangePostgresReplicationBridgeRetirementReply, error) {
	replacement := postgrescandidateaccess.ServingReplacement{
		Identity: actor, AuthorizationRevision: stage.AuthorizationRevision, ExpiresAt: stage.ExpiresAt,
	}
	if !replay || report.ReadInput {
		scope, err := owner.changes.ReadInterruptedPostgresReplicationVerifyServingForRequest(
			ctx, ref, revision, actor, replacement, now,
		)
		if err != nil {
			return nil, err
		}
		delivery, err := encodeInterruptedPostgresReplicationVerifyServingDelivery(scope)
		if err != nil {
			return nil, err
		}
		if !proto.Equal(delivery.GetScope(), request.GetScope()) {
			return nil, errs.New(errs.KindStateConflict, "PostgreSQL interrupted serving verification scope changed")
		}
		if report.ReadInput {
			return owner.readInterruptedPostgresReplicationCommittedRuntime(ctx, ref, revision, scope.Endpoint,
				session, scope.Conditions, request)
		}
	}
	proof := postgrescandidateaccess.ServingRequest{
		GrantRevision: stage.GrantRevision, EndpointProof: stage.Switch.Proof,
		Observation: *report.VerifyServing, Replacement: replacement,
	}
	committed, receipt, err := owner.changes.CommitInterruptedPostgresReplicationVerifyServing(
		ctx, ref, revision, actor, session, stage.SwitchRevision, proof, report.ScopeSHA256, now,
	)
	if err != nil {
		return nil, err
	}
	return executionplan.EncodePostgresReplicationBridgeRetirementReply(request,
		executionplan.PostgresReplicationBridgeRetirementResult{Revision: committed, Evidence: receipt.Proof})
}
