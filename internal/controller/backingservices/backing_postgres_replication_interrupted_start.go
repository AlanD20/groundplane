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

func (owner *InstanceRestoreWork) prepareInterruptedPostgresServingStartDelivery(ctx context.Context,
	ref native.AttemptRef, revision int64, actor workexecution.Identity, session []keyvalue.Condition, now time.Time,
) (*agentpb.BackingChangePostgresReplicationBridgeRetirementDelivery, error) {
	scope, err := owner.changes.ReadInterruptedPostgresReplicationServingStart(ctx, ref, revision, actor, now)
	if kind, _ := errs.KindOf(err); kind == errs.KindStateConflict {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	if scope.Grant.Revision != 0 && now.Before(scope.Grant.ExpiresAt) {
		return nil, nil
	}
	if err := owner.changes.ConfirmInterruptedPostgresReplicationServingStartDelivery(ctx, scope, session); err != nil {
		return nil, err
	}
	return encodeInterruptedPostgresServingStartDelivery(
		scope,
		scope.Grant.Revision != 0,
		scope.ObservationRevision != 0,
	)
}

func encodeInterruptedPostgresServingStartDelivery(scope native.InterruptedPostgresReplicationServingStart,
	includeGrant, includeStarted bool,
) (*agentpb.BackingChangePostgresReplicationBridgeRetirementDelivery, error) {
	return executionplan.EncodePostgresReplicationBridgeRetirementDelivery(
		interruptedPostgresServingStartScope(scope, includeGrant, includeStarted),
	)
}

func interruptedPostgresServingStartScope(scope native.InterruptedPostgresReplicationServingStart,
	includeGrant, includeStarted bool,
) executionplan.PostgresReplicationBridgeRetirementScope {
	wire := interruptedPostgresServingCreateScope(scope.Create, true)
	start := &executionplan.PostgresReplicationInterruptedStartScope{
		Created: scope.Create.Observation, CreatedRevision: scope.Create.ObservationRevision,
		CreatedEvidence: scope.Create.ObservationEvidence, CreatedRecordedAt: scope.Create.ObservationRecordedAt,
	}
	if includeGrant {
		start.Grant = &scope.Grant
	}
	if includeStarted {
		start.Started = &scope.Observation
		start.StartedRevision = scope.ObservationRevision
		start.StartedEvidence = scope.ObservationEvidence
	}
	wire.WriterFenceRecovery.VerifyFinalData.BeforeEnable.Promotion.Shutdown.Storage.Create.Start = start
	return wire
}

func (owner *InstanceRestoreWork) recordInterruptedPostgresServingStart(
	ctx context.Context,
	actor workexecution.Identity,
	session []keyvalue.Condition,
	request *agentpb.BackingChangePostgresReplicationBridgeRetirementRequest,
) (*agentpb.BackingChangePostgresReplicationBridgeRetirementReply, error) {
	claimed, report, err := executionplan.DecodePostgresReplicationInterruptedStartRequest(request, actor)
	if err != nil {
		return nil, err
	}
	forward := claimed.Forward
	view, err := owner.queue.ReadResume(ctx, forward.TaskID, forward.WorkItemID, forward.ID, forward.Executor)
	if err != nil {
		return nil, err
	}
	ref, revision, now := backingChangeAttemptRef(forward), view.Work.ReadRevision, time.Now().UTC()
	start := claimed.WriterFenceRecovery.VerifyFinalData.BeforeEnable.Promotion.Shutdown.Storage.Create.Start
	if start.OriginalRetirement != nil {
		if restart := start.OriginalRetirement.Restart; restart != nil {
			return owner.recordInterruptedPostgresReplicationReplacementRestart(ctx, ref, revision, actor, session,
				restart, request, report, now)
		}
		return owner.recordInterruptedPostgresReplicationOriginalRetirement(ctx, ref, revision, actor, session,
			start.OriginalRetirement, request, report, now)
	}
	if start.VerifyServing != nil {
		replay := view.Checkpoint.Record != nil && view.Checkpoint.Record.Sequence >= 12
		return owner.recordInterruptedPostgresReplicationVerifyServing(ctx, ref, revision, actor, session,
			start.VerifyServing, request, report, replay, now)
	}
	if start.ManagedEndpoint != nil {
		replay := view.Checkpoint.Record != nil && view.Checkpoint.Record.Sequence >= 10
		return owner.recordInterruptedPostgresManagedReplicationEndpoint(ctx, ref, revision, actor, session,
			start.ManagedEndpoint, request, report, replay, now)
	}
	if start.DirectEndpoint != nil {
		replay := view.Checkpoint.Record != nil && view.Checkpoint.Record.Sequence >= 10
		return owner.recordInterruptedPostgresDirectEndpoint(ctx, ref, revision, actor, session, start.DirectEndpoint,
			request, report, replay, now)
	}
	scope, readErr := owner.changes.ReadInterruptedPostgresReplicationServingStart(ctx, ref, revision, actor, now)
	if readErr == nil {
		if report.ReadInput && (start.Started != nil) != (scope.ObservationRevision != 0) {
			return nil, errs.New(errs.KindStateConflict, "PostgreSQL interrupted serving start scope changed")
		}
		delivery, err := encodeInterruptedPostgresServingStartDelivery(scope, start.Grant != nil, start.Started != nil)
		if err != nil {
			return nil, err
		}
		if !proto.Equal(delivery.GetScope(), request.GetScope()) {
			return nil, errs.New(errs.KindStateConflict, "PostgreSQL interrupted serving start scope changed")
		}
	} else if kind, _ := errs.KindOf(readErr); !report.Activate || kind != errs.KindStateConflict {
		return nil, readErr
	}
	if report.Activate {
		committed, receipt, err := owner.changes.CommitInterruptedPostgresReplicationServingActivation(
			ctx, ref, revision, actor, session, start.StartedRevision, start.StartedEvidence,
			*report.Observation, report.ScopeSHA256, now,
		)
		if err != nil {
			return nil, err
		}
		return executionplan.EncodePostgresReplicationBridgeRetirementReply(request,
			executionplan.PostgresReplicationBridgeRetirementResult{Revision: committed, Evidence: receipt.Proof})
	}
	if report.ReadInput {
		return owner.readInterruptedPostgresServingStartInput(ctx, ref, revision, actor, session, scope, request, now)
	}
	if report.Grant != nil {
		saved := scope.Grant
		saved.Replay = report.Grant.Replay
		if saved != *report.Grant || !report.Grant.Replay &&
			(scope.GrantActor != actor || scope.GrantScopeSHA256 != report.ScopeSHA256) {
			return nil, errs.New(errs.KindStateConflict, "PostgreSQL interrupted serving start grant changed")
		}
	}
	result, err := owner.commitInterruptedPostgresServingStartReport(ctx, ref, revision, actor, session, report, now)
	if err != nil {
		return nil, err
	}
	return executionplan.EncodePostgresReplicationBridgeRetirementReply(request, result)
}

func (owner *InstanceRestoreWork) readInterruptedPostgresServingStartInput(
	ctx context.Context,
	ref native.AttemptRef,
	revision int64,
	actor workexecution.Identity,
	session []keyvalue.Condition,
	scope native.InterruptedPostgresReplicationServingStart,
	request *agentpb.BackingChangePostgresReplicationBridgeRetirementRequest,
	now time.Time,
) (*agentpb.BackingChangePostgresReplicationBridgeRetirementReply, error) {
	input, err := owner.changes.ReadInterruptedPostgresReplicationServingStartInput(ctx, ref, revision, actor, now)
	if err != nil {
		return nil, err
	}
	defer input.Clear()
	if input.CandidateInput != scope.Create.CandidateInput || input.ArtifactID != scope.Create.ArtifactID ||
		input.ManagedInput != scope.Create.ManagedInput {
		return nil, errs.New(errs.KindStateConflict, "PostgreSQL interrupted serving configuration changed")
	}
	if err := owner.changes.ConfirmInterruptedPostgresReplicationServingStartInput(ctx, input, session); err != nil {
		return nil, err
	}
	return encodeInterruptedPostgresServingRuntimeReply(
		request,
		scope.Create.Storage.Shutdown.Promotion.WriterFence.Plan,
		scope.Create.ObservationRevision,
		input,
	)
}

func (owner *InstanceRestoreWork) commitInterruptedPostgresServingStartReport(ctx context.Context,
	ref native.AttemptRef, revision int64, actor workexecution.Identity, session []keyvalue.Condition,
	report executionplan.PostgresReplicationInterruptedStartReport, now time.Time,
) (executionplan.PostgresReplicationBridgeRetirementResult, error) {
	var zero executionplan.PostgresReplicationBridgeRetirementResult
	if report.Admit {
		prepared, err := owner.changes.PrepareInterruptedPostgresReplicationServingStart(ctx, ref, revision,
			actor, true, report.ScopeSHA256, now)
		if err != nil {
			return zero, err
		}
		committed, err := owner.changes.CommitInterruptedPostgresReplicationServingStart(ctx, prepared, session)
		grant := prepared.Grant
		grant.Revision = committed
		return executionplan.PostgresReplicationBridgeRetirementResult{
			Revision: committed, Evidence: prepared.Evidence, ServingRecoveryStartGrant: &grant,
		}, err
	}
	prepared, err := owner.changes.PrepareInterruptedPostgresReplicationServingStarted(ctx, ref, revision,
		actor, *report.Observation, report.ScopeSHA256, now)
	if err != nil {
		return zero, err
	}
	committed, err := owner.changes.CommitInterruptedPostgresReplicationServingStarted(
		ctx,
		prepared,
		session,
	)
	return executionplan.PostgresReplicationBridgeRetirementResult{
		Revision: committed, Evidence: prepared.Evidence, ServingRecoveryStarted: &prepared.Observation,
	}, err
}
