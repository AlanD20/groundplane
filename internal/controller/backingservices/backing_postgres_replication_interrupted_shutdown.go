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

func (owner *InstanceRestoreWork) prepareInterruptedPostgresPrivateShutdownDelivery(ctx context.Context,
	ref native.AttemptRef, revision int64, actor workexecution.Identity, session []keyvalue.Condition, now time.Time,
) (*agentpb.BackingChangePostgresReplicationBridgeRetirementDelivery, error) {
	scope, err := owner.changes.ReadInterruptedPostgresReplicationPrivateShutdown(ctx, ref, revision, actor, now)
	if kind, _ := errs.KindOf(err); kind == errs.KindStateConflict {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	if scope.ObservationRevision != 0 || scope.Grant.Revision != 0 && now.Before(scope.Grant.ExpiresAt) {
		return nil, nil
	}
	if err := owner.changes.ConfirmInterruptedPostgresReplicationPrivateShutdownDelivery(ctx, scope, session); err != nil {
		return nil, err
	}
	return encodeInterruptedPostgresPrivateShutdownDelivery(scope, scope.Grant.Revision != 0)
}

func encodeInterruptedPostgresPrivateShutdownDelivery(scope native.InterruptedPostgresReplicationPrivateShutdown,
	includeGrant bool,
) (*agentpb.BackingChangePostgresReplicationBridgeRetirementDelivery, error) {
	return executionplan.EncodePostgresReplicationBridgeRetirementDelivery(
		interruptedPostgresPrivateShutdownScope(scope, includeGrant),
	)
}

func interruptedPostgresPrivateShutdownScope(scope native.InterruptedPostgresReplicationPrivateShutdown,
	includeGrant bool,
) executionplan.PostgresReplicationBridgeRetirementScope {
	wire := interruptedPostgresPrivatePromotionScope(scope.Promotion, true)
	shutdown := &executionplan.PostgresReplicationInterruptedShutdownScope{
		Promotion: scope.Promotion.Observation, PromotionRevision: scope.Promotion.ObservationRevision,
		PromotionEvidence: scope.Promotion.ObservationEvidence, PromotionRecordedAt: scope.Promotion.ObservationRecordedAt,
	}
	if includeGrant {
		shutdown.Grant = &scope.Grant
	}
	wire.WriterFenceRecovery.VerifyFinalData.BeforeEnable.Promotion.Shutdown = shutdown
	return wire
}

func (owner *InstanceRestoreWork) recordInterruptedPostgresPrivateShutdown(
	ctx context.Context,
	actor workexecution.Identity,
	session []keyvalue.Condition,
	request *agentpb.BackingChangePostgresReplicationBridgeRetirementRequest,
) (*agentpb.BackingChangePostgresReplicationBridgeRetirementReply, error) {
	claimed, report, err := executionplan.DecodePostgresReplicationInterruptedShutdownRequest(request, actor)
	if err != nil {
		return nil, err
	}
	forward := claimed.Forward
	view, err := owner.queue.ReadResume(ctx, forward.TaskID, forward.WorkItemID, forward.ID, forward.Executor)
	if err != nil {
		return nil, err
	}
	ref, revision, now := backingChangeAttemptRef(forward), view.Work.ReadRevision, time.Now().UTC()
	scope, err := owner.changes.ReadInterruptedPostgresReplicationPrivateShutdown(ctx, ref, revision, actor, now)
	if err != nil {
		return nil, err
	}
	priorGrant := claimed.WriterFenceRecovery.VerifyFinalData.BeforeEnable.Promotion.Shutdown.Grant
	delivery, err := encodeInterruptedPostgresPrivateShutdownDelivery(scope, priorGrant != nil)
	if err != nil {
		return nil, err
	}
	if !proto.Equal(delivery.GetScope(), request.GetScope()) {
		return nil, errs.New(errs.KindStateConflict, "PostgreSQL interrupted private shutdown scope changed")
	}
	if report.Grant != nil {
		saved := scope.Grant
		saved.Replay = report.Grant.Replay
		if saved != *report.Grant || !report.Grant.Replay &&
			(scope.GrantActor != actor || scope.GrantScopeSHA256 != report.ScopeSHA256) {
			return nil, errs.New(errs.KindStateConflict, "PostgreSQL interrupted private shutdown grant changed")
		}
	}
	result, err := owner.commitInterruptedPostgresPrivateShutdownReport(ctx, ref, revision, actor, session, report, now)
	if err != nil {
		return nil, err
	}
	return executionplan.EncodePostgresReplicationBridgeRetirementReply(request, result)
}

func (owner *InstanceRestoreWork) commitInterruptedPostgresPrivateShutdownReport(ctx context.Context,
	ref native.AttemptRef, revision int64, actor workexecution.Identity, session []keyvalue.Condition,
	report executionplan.PostgresReplicationInterruptedShutdownReport, now time.Time,
) (executionplan.PostgresReplicationBridgeRetirementResult, error) {
	var zero executionplan.PostgresReplicationBridgeRetirementResult
	if report.Admit {
		prepared, err := owner.changes.PrepareInterruptedPostgresReplicationPrivateShutdown(ctx, ref, revision,
			actor, true, report.ScopeSHA256, now)
		if err != nil {
			return zero, err
		}
		committed, err := owner.changes.CommitInterruptedPostgresReplicationPrivateShutdown(ctx, prepared, session)
		grant := prepared.Grant
		grant.Revision = committed
		return executionplan.PostgresReplicationBridgeRetirementResult{
			Revision: committed, Evidence: prepared.Evidence, PrivateShutdownGrant: &grant,
		}, err
	}
	prepared, err := owner.changes.PrepareInterruptedPostgresReplicationPrivateShutdownObservation(ctx, ref, revision,
		actor, *report.Observation, report.ScopeSHA256, now)
	if err != nil {
		return zero, err
	}
	committed, err := owner.changes.CommitInterruptedPostgresReplicationPrivateShutdownObservation(
		ctx,
		prepared,
		session,
	)
	return executionplan.PostgresReplicationBridgeRetirementResult{
		Revision: committed, Evidence: prepared.Evidence, PrivateShutdownObserved: &prepared.Observation,
	}, err
}
