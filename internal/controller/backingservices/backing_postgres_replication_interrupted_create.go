package backingservices

import (
	"bytes"
	"context"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	native "github.com/AlanD20/groundplane/internal/infra/etcd/backingchange"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

func (owner *InstanceRestoreWork) prepareInterruptedPostgresServingCreateDelivery(ctx context.Context,
	ref native.AttemptRef, revision int64, actor workexecution.Identity, session []keyvalue.Condition, now time.Time,
) (*agentpb.BackingChangePostgresReplicationBridgeRetirementDelivery, error) {
	scope, err := owner.changes.ReadInterruptedPostgresReplicationServingCreate(ctx, ref, revision, actor, now)
	if kind, _ := errs.KindOf(err); kind == errs.KindStateConflict {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	if scope.ObservationRevision != 0 || scope.Grant.Revision != 0 && now.Before(scope.Grant.ExpiresAt) {
		return nil, nil
	}
	if err := owner.changes.ConfirmInterruptedPostgresReplicationServingCreateDelivery(ctx, scope, session); err != nil {
		return nil, err
	}
	return encodeInterruptedPostgresServingCreateDelivery(scope, scope.Grant.Revision != 0)
}

func encodeInterruptedPostgresServingCreateDelivery(scope native.InterruptedPostgresReplicationServingCreate,
	includeGrant bool,
) (*agentpb.BackingChangePostgresReplicationBridgeRetirementDelivery, error) {
	return executionplan.EncodePostgresReplicationBridgeRetirementDelivery(
		interruptedPostgresServingCreateScope(scope, includeGrant),
	)
}

func interruptedPostgresServingCreateScope(scope native.InterruptedPostgresReplicationServingCreate,
	includeGrant bool,
) executionplan.PostgresReplicationBridgeRetirementScope {
	wire := interruptedPostgresStorageTransferScope(scope.Storage, true)
	create := &executionplan.PostgresReplicationInterruptedCreateScope{
		Storage: scope.Storage.Observation, StorageRevision: scope.Storage.ObservationRevision,
		StorageEvidence: scope.Storage.ObservationEvidence, StorageRecordedAt: scope.Storage.ObservationRecordedAt,
		CandidateInput: scope.CandidateInput, ArtifactID: scope.ArtifactID, ManagedInput: scope.ManagedInput,
	}
	if includeGrant {
		create.Grant = &scope.Grant
	}
	wire.WriterFenceRecovery.VerifyFinalData.BeforeEnable.Promotion.Shutdown.Storage.Create = create
	return wire
}

func (owner *InstanceRestoreWork) recordInterruptedPostgresServingCreate(
	ctx context.Context,
	actor workexecution.Identity,
	session []keyvalue.Condition,
	request *agentpb.BackingChangePostgresReplicationBridgeRetirementRequest,
) (*agentpb.BackingChangePostgresReplicationBridgeRetirementReply, error) {
	claimed, report, err := executionplan.DecodePostgresReplicationInterruptedCreateRequest(request, actor)
	if err != nil {
		return nil, err
	}
	forward := claimed.Forward
	view, err := owner.queue.ReadResume(ctx, forward.TaskID, forward.WorkItemID, forward.ID, forward.Executor)
	if err != nil {
		return nil, err
	}
	ref, revision, now := backingChangeAttemptRef(forward), view.Work.ReadRevision, time.Now().UTC()
	scope, err := owner.changes.ReadInterruptedPostgresReplicationServingCreate(ctx, ref, revision, actor, now)
	if err != nil {
		return nil, err
	}
	priorGrant := claimed.WriterFenceRecovery.VerifyFinalData.BeforeEnable.Promotion.Shutdown.Storage.Create.Grant
	delivery, err := encodeInterruptedPostgresServingCreateDelivery(scope, priorGrant != nil)
	if err != nil {
		return nil, err
	}
	if !proto.Equal(delivery.GetScope(), request.GetScope()) {
		return nil, errs.New(errs.KindStateConflict, "PostgreSQL interrupted serving create scope changed")
	}
	if report.ReadInput {
		return owner.readInterruptedPostgresServingCreateInput(ctx, ref, revision, actor, session, scope, request, now)
	}
	if report.Grant != nil {
		saved := scope.Grant
		saved.Replay = report.Grant.Replay
		if saved != *report.Grant || !report.Grant.Replay &&
			(scope.GrantActor != actor || scope.GrantScopeSHA256 != report.ScopeSHA256) {
			return nil, errs.New(errs.KindStateConflict, "PostgreSQL interrupted serving create grant changed")
		}
	}
	result, err := owner.commitInterruptedPostgresServingCreateReport(ctx, ref, revision, actor, session, report, now)
	if err != nil {
		return nil, err
	}
	return executionplan.EncodePostgresReplicationBridgeRetirementReply(request, result)
}

func (owner *InstanceRestoreWork) readInterruptedPostgresServingCreateInput(
	ctx context.Context,
	ref native.AttemptRef,
	revision int64,
	actor workexecution.Identity,
	session []keyvalue.Condition,
	scope native.InterruptedPostgresReplicationServingCreate,
	request *agentpb.BackingChangePostgresReplicationBridgeRetirementRequest,
	now time.Time,
) (*agentpb.BackingChangePostgresReplicationBridgeRetirementReply, error) {
	input, err := owner.changes.ReadInterruptedPostgresReplicationServingCreateInput(ctx, ref, revision, actor, now)
	if err != nil {
		return nil, err
	}
	defer input.Clear()
	if input.CandidateInput != scope.CandidateInput || input.ArtifactID != scope.ArtifactID ||
		input.ManagedInput != scope.ManagedInput {
		return nil, errs.New(errs.KindStateConflict, "PostgreSQL interrupted serving configuration changed")
	}
	if err := owner.changes.ConfirmInterruptedPostgresReplicationServingCreateInput(ctx, input, session); err != nil {
		return nil, err
	}
	return encodeInterruptedPostgresServingRuntimeReply(request, scope.Storage.Shutdown.Promotion.WriterFence.Plan,
		scope.Storage.ObservationRevision, input)
}

func encodeInterruptedPostgresServingRuntimeReply(
	request *agentpb.BackingChangePostgresReplicationBridgeRetirementRequest,
	plan backingchange.Plan,
	revision int64,
	input native.InterruptedPostgresReplicationServingCreateInput,
) (*agentpb.BackingChangePostgresReplicationBridgeRetirementReply, error) {
	wire := &agentpb.BackingChangePostgresReplicationServingInput{}
	var err error
	if input.ManagedEndpoint != nil {
		wire.ManagedEndpointAuthority, wire.ManagedEndpointInput, err = executionplan.CaptureManagedEndpointAuthority(
			plan, *input.ManagedEndpoint)
		if err != nil {
			return nil, err
		}
	}
	wire.RuntimeInput = bytes.Clone(input.RuntimeInput)
	reply, err := executionplan.EncodePostgresReplicationBridgeRetirementReply(request,
		executionplan.PostgresReplicationBridgeRetirementResult{Revision: revision,
			Evidence: input.CandidateInput, ServingRuntimeInput: wire})
	if err != nil {
		clear(wire.RuntimeInput)
	}
	return reply, err
}

func (owner *InstanceRestoreWork) commitInterruptedPostgresServingCreateReport(ctx context.Context,
	ref native.AttemptRef, revision int64, actor workexecution.Identity, session []keyvalue.Condition,
	report executionplan.PostgresReplicationInterruptedCreateReport, now time.Time,
) (executionplan.PostgresReplicationBridgeRetirementResult, error) {
	var zero executionplan.PostgresReplicationBridgeRetirementResult
	if report.Admit {
		prepared, err := owner.changes.PrepareInterruptedPostgresReplicationServingCreate(ctx, ref, revision,
			actor, true, report.ScopeSHA256, now)
		if err != nil {
			return zero, err
		}
		committed, err := owner.changes.CommitInterruptedPostgresReplicationServingCreate(ctx, prepared, session)
		grant := prepared.Grant
		grant.Revision = committed
		return executionplan.PostgresReplicationBridgeRetirementResult{
			Revision: committed, Evidence: prepared.Evidence, ServingRecoveryCreateGrant: &grant,
		}, err
	}
	prepared, err := owner.changes.PrepareInterruptedPostgresReplicationServingCreated(ctx, ref, revision,
		actor, *report.Observation, report.ScopeSHA256, now)
	if err != nil {
		return zero, err
	}
	committed, err := owner.changes.CommitInterruptedPostgresReplicationServingCreated(
		ctx,
		prepared,
		session,
	)
	return executionplan.PostgresReplicationBridgeRetirementResult{
		Revision: committed, Evidence: prepared.Evidence, ServingRecoveryCreated: &prepared.Observation,
	}, err
}
