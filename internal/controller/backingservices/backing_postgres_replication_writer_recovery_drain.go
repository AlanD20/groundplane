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

func interruptedPostgresWriterRecoveryDrainBaseline(scope native.InterruptedPostgresReplicationWriterFence,
) executionplan.PostgresReplicationWriterFenceCutoffScope {
	return executionplan.PostgresReplicationWriterFenceCutoffScope{
		Observation: scope.RecoveryObservation, Revision: scope.RecoveryObservationRevision, Evidence: scope.RecoveryObservationEvidence,
	}
}

func encodeInterruptedPostgresWriterRecoveryDrainDelivery(scope native.InterruptedPostgresReplicationWriterFence,
	priorRevision int64,
) (*agentpb.BackingChangePostgresReplicationBridgeRetirementDelivery, error) {
	wire := interruptedPostgresWriterFenceScope(scope)
	drain := &executionplan.PostgresReplicationWriterRecoveryDrainScope{
		Baseline: interruptedPostgresWriterRecoveryDrainBaseline(scope),
	}
	if priorRevision != 0 {
		switch {
		case scope.RecoveryDrainGrant != nil && scope.RecoveryDrainGrant.Revision == priorRevision:
			drain.Grant, drain.GrantEvidence = scope.RecoveryDrainGrant, scope.RecoveryDrainGrantEvidence
		case scope.RecoveryDrainPrior != nil && scope.RecoveryDrainPrior.Revision == priorRevision:
			drain.Grant, drain.GrantEvidence = scope.RecoveryDrainPrior, scope.RecoveryDrainPriorEvidence
		default:
			return nil, errs.New(errs.KindStateConflict, "PostgreSQL writer recovery drain scope changed")
		}
	}
	wire.WriterFenceRecovery.DrainRecovery = drain
	return executionplan.EncodePostgresReplicationBridgeRetirementDelivery(wire)
}

func (owner *InstanceRestoreWork) continueInterruptedPostgresWriterRecoveryDrain(ctx context.Context,
	actor workexecution.Identity, session []keyvalue.Condition,
	request *agentpb.BackingChangePostgresReplicationBridgeRetirementRequest,
) (*agentpb.BackingChangePostgresReplicationBridgeRetirementReply, error) {
	claimed, preflight, receipt, err := executionplan.DecodePostgresReplicationWriterRecoveryDrainRequest(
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
	ref, revision, now := backingChangeAttemptRef(forward), view.Work.ReadRevision, time.Now().UTC()
	scope, err := owner.changes.ReadInterruptedPostgresReplicationWriterFence(
		ctx, ref, revision, actor, now, owner.readInterruptedPostgresReplicationWriterFenceAuthority,
	)
	if err != nil {
		return nil, err
	}
	drain := claimed.WriterFenceRecovery.DrainRecovery
	var priorRevision int64
	if drain.Grant != nil {
		priorRevision = drain.Grant.Revision
	}
	delivery, err := encodeInterruptedPostgresWriterRecoveryDrainDelivery(scope, priorRevision)
	if err != nil {
		return nil, err
	}
	if !proto.Equal(delivery.GetScope(), request.GetScope()) {
		return nil, errs.New(errs.KindStateConflict, "PostgreSQL writer recovery drain scope changed")
	}
	var prepared native.PreparedInterruptedPostgresReplicationWriterRecoveryDrain
	if receipt != nil {
		prepared, err = owner.changes.PrepareInterruptedPostgresReplicationWriterRecoveryDrained(
			ctx, ref, revision, actor, *receipt, now, owner.readInterruptedPostgresReplicationWriterFenceAuthority,
		)
	} else {
		prepared, err = owner.changes.PrepareInterruptedPostgresReplicationWriterRecoveryDrain(
			ctx, ref, revision, actor, priorRevision, drain.Baseline.Revision, drain.Baseline.Evidence,
			*preflight, now, owner.readInterruptedPostgresReplicationWriterFenceAuthority,
		)
	}
	if err != nil {
		return nil, err
	}
	committed, err := owner.changes.CommitInterruptedPostgresReplicationWriterRecoveryDrain(ctx, prepared, session)
	if err != nil {
		return nil, err
	}
	result := executionplan.PostgresReplicationBridgeRetirementResult{
		WriterRecoveryDrained: prepared.Receipt, Revision: committed, Evidence: prepared.Evidence,
	}
	if preflight != nil {
		prepared.Grant.Revision = committed
		result.WriterRecoveryDrainGrant = &prepared.Grant
	}
	return executionplan.EncodePostgresReplicationBridgeRetirementReply(request, result)
}
