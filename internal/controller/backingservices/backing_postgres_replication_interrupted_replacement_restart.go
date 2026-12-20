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

func (owner *InstanceRestoreWork) prepareInterruptedPostgresReplicationReplacementRestartDelivery(ctx context.Context,
	ref native.AttemptRef, revision int64, actor workexecution.Identity, session []keyvalue.Condition, now time.Time,
) (*agentpb.BackingChangePostgresReplicationBridgeRetirementDelivery, error) {
	scope, err := owner.changes.ReadInterruptedPostgresReplicationReplacementRestart(ctx, ref, revision, actor, now)
	if kind, _ := errs.KindOf(err); kind == errs.KindStateConflict {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	if scope.Grant != nil && now.Before(scope.Grant.ExpiresAt) {
		return nil, nil
	}
	endpoint, err := owner.changes.ReadInterruptedPostgresReplicationRestartEndpoint(ctx, ref, revision, actor, now)
	if err != nil {
		return nil, err
	}
	if err := owner.changes.ConfirmInterruptedPostgresReplicationReplacementRestartDelivery(ctx, scope, session, endpoint.Conditions); err != nil {
		return nil, err
	}
	return encodeInterruptedPostgresReplacementRestartDelivery(endpoint, scope)
}

func encodeInterruptedPostgresReplacementRestartDelivery(endpoint native.InterruptedPostgresReplicationServingEndpoint,
	scope native.InterruptedPostgresReplicationReplacementRestart,
) (*agentpb.BackingChangePostgresReplicationBridgeRetirementDelivery, error) {
	restart := &executionplan.PostgresReplicationInterruptedReplacementRestartScope{
		OriginalRetired: scope.OriginalRetired, OriginalRetiredRevision: scope.OriginalRetiredRevision,
		OriginalRetiredProof: scope.OriginalRetiredProof, Grant: scope.Grant,
	}
	return executionplan.EncodePostgresReplicationBridgeRetirementDelivery(
		interruptedPostgresRetirementWire(endpoint, scope.Retirement, restart),
	)
}

func (owner *InstanceRestoreWork) recordInterruptedPostgresReplicationReplacementRestart(ctx context.Context,
	ref native.AttemptRef, revision int64, actor workexecution.Identity, session []keyvalue.Condition,
	stage *executionplan.PostgresReplicationInterruptedReplacementRestartScope,
	request *agentpb.BackingChangePostgresReplicationBridgeRetirementRequest,
	report executionplan.PostgresReplicationInterruptedStartReport, now time.Time,
) (*agentpb.BackingChangePostgresReplicationBridgeRetirementReply, error) {
	if report.ReplacementRestarted != nil {
		committed, proof, err := owner.changes.CommitInterruptedPostgresReplicationReplacementRestarted(
			ctx,
			ref,
			revision,
			actor,
			session,
			*report.RestartGrant,
			*report.ReplacementRestarted,
			report.ScopeSHA256,
			now,
		)
		if err != nil {
			return nil, err
		}
		return executionplan.EncodePostgresReplicationBridgeRetirementReply(request,
			executionplan.PostgresReplicationBridgeRetirementResult{
				Revision: committed, Evidence: proof, ServingRecoveryReplacementRestarted: report.ReplacementRestarted,
			})
	}
	scope, err := owner.changes.ReadInterruptedPostgresReplicationReplacementRestart(ctx, ref, revision, actor, now)
	if err != nil {
		return nil, err
	}
	endpoint, err := owner.changes.ReadInterruptedPostgresReplicationRestartEndpoint(ctx, ref, revision, actor, now)
	if err != nil {
		return nil, err
	}
	expected := scope
	if report.AdmitRestart {
		expected.Grant = nil
	}
	delivery, err := encodeInterruptedPostgresReplacementRestartDelivery(endpoint, expected)
	if err != nil {
		return nil, err
	}
	if !proto.Equal(delivery.GetScope(), request.GetScope()) {
		return nil, errs.New(errs.KindStateConflict, "PostgreSQL interrupted replacement restart policy scope changed")
	}
	if report.AdmitRestart {
		guards, err := keyvalue.MergeExactGuards(endpoint.Conditions, session)
		if err != nil {
			return nil, err
		}
		admitted, err := owner.changes.AdmitInterruptedPostgresReplicationReplacementRestart(
			ctx, ref, revision, actor, guards, stage.OriginalRetiredRevision, report.ScopeSHA256, now,
		)
		if err != nil {
			return nil, err
		}
		return executionplan.EncodePostgresReplicationBridgeRetirementReply(request,
			executionplan.PostgresReplicationBridgeRetirementResult{
				Revision: admitted.Grant.Revision, ServingRecoveryReplacementRestartGrant: admitted.Grant,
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
