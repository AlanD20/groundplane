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

func (owner *InstanceRestoreWork) prepareInterruptedPostgresPrivatePromotionDelivery(ctx context.Context,
	ref native.AttemptRef, revision int64, actor workexecution.Identity, session []keyvalue.Condition, now time.Time,
) (*agentpb.BackingChangePostgresReplicationBridgeRetirementDelivery, error) {
	scope, err := owner.changes.ReadInterruptedPostgresReplicationPrivatePromotion(ctx, ref, revision, actor, now)
	if kind, _ := errs.KindOf(err); kind == errs.KindStateConflict {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	if scope.ObservationRevision != 0 || scope.Grant.Revision != 0 && now.Before(scope.Grant.ExpiresAt) {
		return nil, nil
	}
	if err := owner.changes.ConfirmInterruptedPostgresReplicationPrivatePromotionDelivery(ctx, scope, session); err != nil {
		return nil, err
	}
	return encodeInterruptedPostgresPrivatePromotionDelivery(scope, scope.Grant.Revision != 0)
}

func encodeInterruptedPostgresPrivatePromotionDelivery(scope native.InterruptedPostgresReplicationPrivatePromotion,
	includeGrant bool,
) (*agentpb.BackingChangePostgresReplicationBridgeRetirementDelivery, error) {
	return executionplan.EncodePostgresReplicationBridgeRetirementDelivery(
		interruptedPostgresPrivatePromotionScope(scope, includeGrant),
	)
}

func interruptedPostgresPrivatePromotionScope(scope native.InterruptedPostgresReplicationPrivatePromotion,
	includeGrant bool,
) executionplan.PostgresReplicationBridgeRetirementScope {
	wire := interruptedPostgresBeforeEnableScope(scope.InterruptedPostgresReplicationEnableCandidate)
	promotion := &executionplan.PostgresReplicationInterruptedPromotionScope{
		Intent: scope.Intent, EnableEvidence: scope.EnableEvidence, EnableRecordedAt: scope.EnableRecordedAt, Readback: scope.BeforeEnable,
	}
	if includeGrant {
		promotion.Grant = &scope.Grant
	}
	wire.WriterFenceRecovery.VerifyFinalData.BeforeEnable.Promotion = promotion
	return wire
}

func (owner *InstanceRestoreWork) recordInterruptedPostgresPrivatePromotion(
	ctx context.Context,
	actor workexecution.Identity,
	session []keyvalue.Condition,
	request *agentpb.BackingChangePostgresReplicationBridgeRetirementRequest,
) (*agentpb.BackingChangePostgresReplicationBridgeRetirementReply, error) {
	claimed, report, err := executionplan.DecodePostgresReplicationInterruptedPromotionRequest(request, actor)
	if err != nil {
		return nil, err
	}
	forward := claimed.Forward
	view, err := owner.queue.ReadResume(ctx, forward.TaskID, forward.WorkItemID, forward.ID, forward.Executor)
	if err != nil {
		return nil, err
	}
	ref, revision, now := backingChangeAttemptRef(forward), view.Work.ReadRevision, time.Now().UTC()
	scope, err := owner.changes.ReadInterruptedPostgresReplicationPrivatePromotion(ctx, ref, revision, actor, now)
	if err != nil {
		return nil, err
	}
	priorGrant := claimed.WriterFenceRecovery.VerifyFinalData.BeforeEnable.Promotion.Grant
	delivery, err := encodeInterruptedPostgresPrivatePromotionDelivery(scope, priorGrant != nil)
	if err != nil {
		return nil, err
	}
	if !proto.Equal(delivery.GetScope(), request.GetScope()) {
		return nil, errs.New(errs.KindStateConflict, "PostgreSQL interrupted private promotion scope changed")
	}
	if report.Grant != nil {
		saved := scope.Grant
		saved.Replay = report.Grant.Replay
		if saved != *report.Grant || !report.Grant.Replay &&
			(scope.GrantActor != actor || scope.GrantScopeSHA256 != report.ScopeSHA256) {
			return nil, errs.New(errs.KindStateConflict, "PostgreSQL interrupted private promotion grant changed")
		}
	}
	result, err := owner.commitInterruptedPostgresPrivatePromotionReport(
		ctx,
		ref,
		revision,
		actor,
		session,
		report,
		now,
	)
	if err != nil {
		return nil, err
	}
	return executionplan.EncodePostgresReplicationBridgeRetirementReply(request, result)
}

func (owner *InstanceRestoreWork) commitInterruptedPostgresPrivatePromotionReport(ctx context.Context,
	ref native.AttemptRef, revision int64, actor workexecution.Identity, session []keyvalue.Condition,
	report executionplan.PostgresReplicationInterruptedPromotionReport, now time.Time,
) (executionplan.PostgresReplicationBridgeRetirementResult, error) {
	var zero executionplan.PostgresReplicationBridgeRetirementResult
	if report.Preflight != nil {
		prepared, err := owner.changes.PrepareInterruptedPostgresReplicationPrivatePromotion(ctx, ref, revision,
			actor, report.Preflight, report.ScopeSHA256, now)
		if err != nil {
			return zero, err
		}
		committed, err := owner.changes.CommitInterruptedPostgresReplicationPrivatePromotion(ctx, prepared, session)
		grant := prepared.Grant
		grant.Revision = committed
		return executionplan.PostgresReplicationBridgeRetirementResult{
			Revision: committed, Evidence: prepared.Evidence, PrivatePromotionGrant: &grant,
		}, err
	}
	prepared, err := owner.changes.PrepareInterruptedPostgresReplicationPrivatePromotionObservation(ctx, ref, revision,
		actor, *report.Observation, report.ScopeSHA256, now)
	if err != nil {
		return zero, err
	}
	committed, err := owner.changes.CommitInterruptedPostgresReplicationPrivatePromotionObservation(
		ctx,
		prepared,
		session,
	)
	return executionplan.PostgresReplicationBridgeRetirementResult{
		Revision: committed, Evidence: prepared.Evidence, PrivatePromotionObserved: &prepared.Observation,
	}, err
}
