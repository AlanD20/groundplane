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

func encodeInterruptedPostgresWriterFenceAttachedDelivery(scope native.InterruptedPostgresReplicationWriterFence,
) (*agentpb.BackingChangePostgresReplicationBridgeRetirementDelivery, error) {
	wire := interruptedPostgresWriterFenceScope(scope)
	wire.WriterFenceRecovery.Attached = &executionplan.PostgresReplicationWriterFenceAttachedScope{
		Observation: scope.RecoveryObservation, Revision: scope.RecoveryObservationRevision, Evidence: scope.RecoveryObservationEvidence,
	}
	return executionplan.EncodePostgresReplicationBridgeRetirementDelivery(wire)
}

func (owner *InstanceRestoreWork) admitInterruptedPostgresWriterFenceAttached(ctx context.Context,
	actor workexecution.Identity, session []keyvalue.Condition,
	request *agentpb.BackingChangePostgresReplicationBridgeRetirementRequest,
) (*agentpb.BackingChangePostgresReplicationBridgeRetirementReply, error) {
	claimed, digest, err := executionplan.DecodePostgresReplicationWriterFenceAttachedAdmissionRequest(request, actor)
	if err != nil {
		return nil, err
	}
	forward := claimed.Forward
	view, err := owner.queue.ReadResume(ctx, forward.TaskID, forward.WorkItemID, forward.ID, forward.Executor)
	if err != nil {
		return nil, err
	}
	ref, revision, now := backingChangeAttemptRef(forward), view.Work.ReadRevision, time.Now().UTC()
	current, err := owner.changes.ReadInterruptedPostgresReplicationWriterFence(ctx, ref, revision, actor, now,
		owner.readInterruptedPostgresReplicationWriterFenceAuthority)
	if err != nil {
		return nil, err
	}
	if current.Grant.Revision == 0 {
		delivery, err := encodeInterruptedPostgresWriterFenceAttachedDelivery(current)
		if err != nil {
			return nil, err
		}
		if !proto.Equal(delivery.GetScope(), request.GetScope()) {
			return nil, errs.New(errs.KindStateConflict, "PostgreSQL attached writer preflight scope changed")
		}
	}
	attached := claimed.WriterFenceRecovery.Attached
	prepared, err := owner.changes.AdmitInterruptedPostgresReplicationWriterFence(
		ctx, ref, revision, actor, attached.Revision, attached.Evidence, digest, now,
		owner.readInterruptedPostgresReplicationWriterFenceAuthority, session,
	)
	if err != nil {
		return nil, err
	}
	return executionplan.EncodePostgresReplicationBridgeRetirementReply(request,
		executionplan.PostgresReplicationBridgeRetirementResult{
			Revision: prepared.Grant.Revision, WriterFenceRecoveryAttachedGrant: &prepared.Grant,
		})
}

func (owner *InstanceRestoreWork) recordInterruptedPostgresWriterFenceAttached(ctx context.Context,
	actor workexecution.Identity, session []keyvalue.Condition,
	request *agentpb.BackingChangePostgresReplicationBridgeRetirementRequest,
) (*agentpb.BackingChangePostgresReplicationBridgeRetirementReply, error) {
	claimed, grant, observed, digest, err := executionplan.DecodePostgresReplicationWriterFenceAttachedResultRequest(
		request,
		actor,
	)
	if err != nil {
		return nil, err
	}
	forward := claimed.Forward
	view, err := owner.queue.ReadResume(ctx, forward.TaskID, forward.WorkItemID, forward.ID, forward.Executor)
	if err != nil {
		return nil, err
	}
	ref := backingChangeAttemptRef(forward)
	prepared, revision, err := owner.changes.CommitInterruptedPostgresReplicationWriterFenceResult(
		ctx, ref, view.Work.ReadRevision, actor, grant, observed, digest, time.Now().UTC(),
		owner.readInterruptedPostgresReplicationWriterFenceAuthority, session,
	)
	if err != nil {
		return nil, err
	}
	return encodeInterruptedPostgresWriterObservationReply(request, prepared, revision)
}
