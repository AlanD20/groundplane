package backingservices

import (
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

func canRetryInterruptedPostgresWriterDisconnect(scope native.InterruptedPostgresReplicationWriterFence) bool {
	if scope.Grant.Revision == 0 {
		return false
	}
	if scope.Intent.Original.Target.RestartPolicy == (backingchange.RestartPolicy{Name: "no"}) {
		return scope.RecoveryObservation.State == backingchange.PostgresReplicationWriterAttached
	}
	return scope.RestartExclusion != nil &&
		scope.RecoveryObservation.State == backingchange.PostgresReplicationWriterRestartDisabled
}

func encodeInterruptedPostgresWriterDisconnectRetryDelivery(scope native.InterruptedPostgresReplicationWriterFence,
) (*agentpb.BackingChangePostgresReplicationBridgeRetirementDelivery, error) {
	wire := interruptedPostgresWriterFenceScope(scope)
	retry := &executionplan.PostgresReplicationWriterDisconnectRetryScope{
		Observation: scope.RecoveryObservation, Revision: scope.RecoveryObservationRevision, Evidence: scope.RecoveryObservationEvidence,
	}
	if proof := scope.RestartExclusion; proof != nil &&
		scope.Intent.Original.Target.RestartPolicy != (backingchange.RestartPolicy{Name: "no"}) {
		retry.RestartExclusion, retry.RestartExclusionRevision, retry.RestartExclusionEvidence =
			&proof.Observation, proof.ReplayRevision, proof.Evidence
	}
	wire.WriterFenceRecovery.DisconnectRetry = retry
	return executionplan.EncodePostgresReplicationBridgeRetirementDelivery(wire)
}

func (owner *InstanceRestoreWork) admitInterruptedPostgresWriterDisconnectRetry(ctx context.Context,
	actor workexecution.Identity, session []keyvalue.Condition,
	request *agentpb.BackingChangePostgresReplicationBridgeRetirementRequest,
) (*agentpb.BackingChangePostgresReplicationBridgeRetirementReply, error) {
	claimed, digest, err := executionplan.DecodePostgresReplicationWriterDisconnectRetryAdmissionRequest(request, actor)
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
	if current.DisconnectContinuation == nil {
		delivery, err := encodeInterruptedPostgresWriterDisconnectRetryDelivery(current)
		if err != nil {
			return nil, err
		}
		if !proto.Equal(delivery.GetScope(), request.GetScope()) {
			return nil, errs.New(errs.KindStateConflict, "PostgreSQL writer disconnect retry scope changed")
		}
	}
	retry := claimed.WriterFenceRecovery.DisconnectRetry
	grant, err := owner.changes.AdmitInterruptedPostgresReplicationWriterDisconnectContinuation(
		ctx, ref, revision, actor, retry.Revision, retry.Evidence, digest, now,
		owner.readInterruptedPostgresReplicationWriterFenceAuthority, session,
	)
	if err != nil {
		return nil, err
	}
	return executionplan.EncodePostgresReplicationBridgeRetirementReply(request,
		executionplan.PostgresReplicationBridgeRetirementResult{
			Revision: grant.Revision, WriterFenceRecoveryDisconnectRetryGrant: &grant,
		})
}

func (owner *InstanceRestoreWork) recordInterruptedPostgresWriterDisconnectRetry(ctx context.Context,
	actor workexecution.Identity, session []keyvalue.Condition,
	request *agentpb.BackingChangePostgresReplicationBridgeRetirementRequest,
) (*agentpb.BackingChangePostgresReplicationBridgeRetirementReply, error) {
	claimed, grant, observed, digest, err := executionplan.DecodePostgresReplicationWriterDisconnectRetryResultRequest(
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
	prepared, revision, err := owner.changes.CommitInterruptedPostgresReplicationWriterDisconnectContinuationResult(
		ctx, ref, view.Work.ReadRevision, actor, grant, observed, digest, time.Now().UTC(),
		owner.readInterruptedPostgresReplicationWriterFenceAuthority, session,
	)
	if err != nil {
		return nil, err
	}
	return encodeInterruptedPostgresWriterObservationReply(request, prepared, revision)
}
