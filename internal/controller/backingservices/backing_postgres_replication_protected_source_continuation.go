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

func encodeInterruptedPostgresProtectedSourceContinuationDelivery(
	scope native.InterruptedPostgresReplicationProtectedSourceUndo,
	actor workexecution.Identity,
	predecessor, observationRevision int64,
) (*agentpb.BackingChangePostgresReplicationBridgeRetirementDelivery, error) {
	wire := interruptedPostgresProtectedSourceUndoScope(scope, actor)
	continuation := &executionplan.PostgresReplicationProtectedSourceUndoContinuation{
		Grant: scope.Undo, GrantEvidence: scope.UndoEvidence,
	}
	wire.ProtectedSourceRecovery.FileUndo.Continuation = continuation
	switch {
	case predecessor == 0:
	case predecessor == scope.Continuation.Revision:
		continuation.Previous, continuation.PreviousEvidence = &scope.Continuation, scope.ContinuationEvidence
	case predecessor == scope.PreviousContinuation.Revision:
		continuation.Previous, continuation.PreviousEvidence = &scope.PreviousContinuation, scope.PreviousContinuationEvidence
	default:
		return nil, errs.New(errs.KindStateConflict, "PostgreSQL protected source continuation predecessor changed")
	}
	switch {
	case observationRevision == 0:
	case observationRevision == scope.UndoPartialObservationRevision:
		continuation.Observation, continuation.ObservationRevision = &scope.UndoPartialObservation, observationRevision
		continuation.ObservationEvidence = scope.UndoPartialObservationEvidence
	case observationRevision == scope.Continuation.ObservationRevision:
		continuation.Observation, continuation.ObservationRevision = &scope.Continuation.Observation, observationRevision
		continuation.ObservationEvidence = scope.ContinuationObservationEvidence
	default:
		return nil, errs.New(errs.KindStateConflict, "PostgreSQL protected source partial observation changed")
	}
	return executionplan.EncodePostgresReplicationBridgeRetirementDelivery(wire)
}

func (owner *InstanceRestoreWork) continueInterruptedPostgresProtectedSourceFileUndo(ctx context.Context,
	actor workexecution.Identity, session []keyvalue.Condition,
	request *agentpb.BackingChangePostgresReplicationBridgeRetirementRequest,
) (*agentpb.BackingChangePostgresReplicationBridgeRetirementReply, error) {
	claimed, observed, restored, err := executionplan.DecodePostgresReplicationProtectedSourceUndoContinuationRequest(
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
	scope, err := owner.changes.ReadInterruptedPostgresReplicationProtectedSourceUndoContinuation(
		ctx,
		ref,
		revision,
		actor,
		now,
	)
	if err != nil {
		return nil, err
	}
	continuation := claimed.ProtectedSourceRecovery.FileUndo.Continuation
	var predecessor int64
	if continuation.Previous != nil {
		predecessor = continuation.Previous.Revision
	}
	delivery, err := encodeInterruptedPostgresProtectedSourceContinuationDelivery(
		scope,
		actor,
		predecessor,
		continuation.ObservationRevision,
	)
	if err != nil {
		return nil, err
	}
	if !proto.Equal(delivery.GetScope(), request.GetScope()) {
		return nil, errs.New(
			errs.KindStateConflict,
			"PostgreSQL interrupted protected-source continuation scope changed",
		)
	}
	var result executionplan.PostgresReplicationBridgeRetirementResult
	switch {
	case observed != nil:
		prepared, err := owner.changes.PrepareInterruptedPostgresReplicationProtectedSourceUndoObservation(
			ctx,
			ref,
			revision,
			actor,
			*observed,
			now,
		)
		if err != nil {
			return nil, err
		}
		result.Revision, err = owner.commitPostgresPreparationRecoveryCheckpoint(
			ctx, ref, actor,
			prepared.Change,
			session,
			max(scope.Undo.Revision, predecessor),
			prepared.ReplayRevision,
		)
		if err != nil {
			return nil, err
		}
		result.ProtectedSourceUndoObservation, result.Evidence = &prepared.Observation, prepared.Evidence
	case restored != nil:
		prepared, err := owner.changes.PrepareInterruptedPostgresReplicationProtectedSourceFilesRestored(
			ctx,
			ref,
			revision,
			actor,
			*restored,
			now,
		)
		if err != nil {
			return nil, err
		}
		result.Revision, err = owner.commitPostgresPreparationRecoveryCheckpoint(
			ctx, ref, actor,
			prepared.Change,
			session,
			restored.ContinuationRevision,
			prepared.ReplayRevision,
		)
		if err != nil {
			return nil, err
		}
		result.ProtectedSourceFilesRestored, result.Evidence = &prepared.Restored, prepared.Evidence
	default:
		prepared, err := owner.changes.PrepareInterruptedPostgresReplicationProtectedSourceUndoContinuation(
			ctx, ref, revision, actor, continuation.ObservationRevision, now,
		)
		if err != nil {
			return nil, err
		}
		result.Revision, err = owner.commitPostgresPreparationRecoveryCheckpoint(
			ctx, ref, actor,
			prepared.Change,
			session,
			continuation.ObservationRevision,
			prepared.ReplayRevision,
		)
		if err != nil {
			return nil, err
		}
		prepared.Grant.Revision = result.Revision
		result.ProtectedSourceUndoContinuationGrant, result.Evidence = &prepared.Grant, prepared.Evidence
	}
	return executionplan.EncodePostgresReplicationBridgeRetirementReply(request, result)
}
