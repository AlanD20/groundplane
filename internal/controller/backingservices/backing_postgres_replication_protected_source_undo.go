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

func encodeInterruptedPostgresProtectedSourceUndoDelivery(
	scope native.InterruptedPostgresReplicationProtectedSourceUndo,
	actor workexecution.Identity,
) (*agentpb.BackingChangePostgresReplicationBridgeRetirementDelivery, error) {
	return executionplan.EncodePostgresReplicationBridgeRetirementDelivery(
		interruptedPostgresProtectedSourceUndoScope(scope, actor),
	)
}

func interruptedPostgresProtectedSourceUndoScope(scope native.InterruptedPostgresReplicationProtectedSourceUndo,
	actor workexecution.Identity,
) executionplan.PostgresReplicationBridgeRetirementScope {
	wire := interruptedPostgresProtectedSourceRecoveryScope(scope.InterruptedPostgresReplicationProtectedSource, actor)
	observed, revision := scope.Observation, scope.ObservationRevision
	if scope.Undo.Revision != 0 {
		observed, revision = scope.Undo.Observation, scope.Undo.ObservationRevision
	}
	wire.ProtectedSourceRecovery.FileUndo = &executionplan.PostgresReplicationProtectedSourceFileUndo{
		Observation: observed, Revision: revision, Evidence: scope.UndoObservationEvidence,
	}
	return wire
}

func (owner *InstanceRestoreWork) continueInterruptedPostgresProtectedSourceUndo(
	ctx context.Context,
	actor workexecution.Identity,
	session []keyvalue.Condition,
	request *agentpb.BackingChangePostgresReplicationBridgeRetirementRequest,
) (*agentpb.BackingChangePostgresReplicationBridgeRetirementReply, error) {
	claimed, restored, err := executionplan.DecodePostgresReplicationProtectedSourceFileUndoRequest(request, actor)
	if err != nil {
		return nil, err
	}
	forward := claimed.Forward
	view, err := owner.queue.ReadResume(ctx, forward.TaskID, forward.WorkItemID, forward.ID, forward.Executor)
	if err != nil {
		return nil, err
	}
	ref, revision, now := backingChangeAttemptRef(forward), view.Work.ReadRevision, time.Now().UTC()
	scope, err := owner.changes.ReadInterruptedPostgresReplicationProtectedSourceUndo(ctx, ref, revision, actor, now)
	if err != nil {
		return nil, err
	}
	delivery, err := encodeInterruptedPostgresProtectedSourceUndoDelivery(scope, actor)
	if err != nil {
		return nil, err
	}
	if !proto.Equal(delivery.GetScope(), request.GetScope()) {
		return nil, errs.New(errs.KindStateConflict, "PostgreSQL interrupted protected-source undo scope changed")
	}
	if restored != nil {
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
		committed, err := owner.commitPostgresPreparationRecoveryCheckpoint(
			ctx, ref, actor,
			prepared.Change,
			session,
			restored.UndoRevision,
			prepared.ReplayRevision,
		)
		if err != nil {
			return nil, err
		}
		return executionplan.EncodePostgresReplicationBridgeRetirementReply(
			request,
			executionplan.PostgresReplicationBridgeRetirementResult{
				ProtectedSourceFilesRestored: &prepared.Restored, Revision: committed, Evidence: prepared.Evidence,
			},
		)
	}
	observation := claimed.ProtectedSourceRecovery.FileUndo.Revision
	prepared, err := owner.changes.PrepareInterruptedPostgresReplicationProtectedSourceUndo(
		ctx,
		ref,
		revision,
		actor,
		observation,
		now,
	)
	if err != nil {
		return nil, err
	}
	committed, err := owner.commitPostgresPreparationRecoveryCheckpoint(
		ctx, ref, actor,
		prepared.Change,
		session,
		observation,
		prepared.ReplayRevision,
	)
	if err != nil {
		return nil, err
	}
	prepared.Grant.Revision = committed
	return executionplan.EncodePostgresReplicationBridgeRetirementReply(
		request,
		executionplan.PostgresReplicationBridgeRetirementResult{
			ProtectedSourceFileUndoGrant: &prepared.Grant, Revision: committed, Evidence: prepared.Evidence,
		},
	)
}
