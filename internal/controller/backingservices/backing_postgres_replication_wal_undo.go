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

func encodeInterruptedPostgresWALUndoDelivery(scope native.InterruptedPostgresReplicationWALUndo,
) (*agentpb.BackingChangePostgresReplicationBridgeRetirementDelivery, error) {
	observation := scope.ObservationRevision
	if scope.Undo.Revision != 0 {
		observation = scope.Undo.ObservationRevision
	}
	return encodeInterruptedPostgresWALRecoveryDelivery(scope.InterruptedPostgresReplicationWAL, observation)
}

func (owner *InstanceRestoreWork) continueInterruptedPostgresWALUndo(ctx context.Context, actor workexecution.Identity,
	session []keyvalue.Condition, request *agentpb.BackingChangePostgresReplicationBridgeRetirementRequest,
) (*agentpb.BackingChangePostgresReplicationBridgeRetirementReply, error) {
	claimed, restored, err := executionplan.DecodePostgresReplicationWALUndoRequest(request, actor)
	if err != nil {
		return nil, err
	}
	forward := claimed.Forward
	view, err := owner.queue.ReadResume(ctx, forward.TaskID, forward.WorkItemID, forward.ID, forward.Executor)
	if err != nil {
		return nil, err
	}
	ref, revision, now := backingChangeAttemptRef(forward), view.Work.ReadRevision, time.Now().UTC()
	if restored != nil {
		prepared, err := owner.changes.PrepareInterruptedPostgresReplicationWALRestored(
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
		if err := confirmInterruptedPostgresWALUndoScope(prepared.Scope, request); err != nil {
			keyvalue.ClearMutationValues(prepared.Change.Mutations)
			return nil, err
		}
		var committed int64
		if prepared.Scope.ProtectedSourceTLSRetiredRevision != 0 {
			committed, err = owner.changes.CommitInterruptedPostgresReplicationWALRestored(ctx, prepared, session)
		} else {
			committed, err = owner.commitPostgresPreparationRecoveryCheckpoint(ctx, ref, actor, prepared.Change, session, restored.UndoRevision, prepared.ReplayRevision)
		}
		if err != nil {
			return nil, err
		}
		return executionplan.EncodePostgresReplicationBridgeRetirementReply(
			request,
			executionplan.PostgresReplicationBridgeRetirementResult{
				WALRestored: &prepared.Restored, Revision: committed, Evidence: prepared.Evidence,
			},
		)
	}
	scope, err := owner.changes.ReadInterruptedPostgresReplicationWALUndo(ctx, ref, revision, actor, now)
	if err != nil {
		return nil, err
	}
	if err := confirmInterruptedPostgresWALUndoScope(scope, request); err != nil {
		return nil, err
	}
	observation := claimed.WALRecovery.UndoObservationRevision
	prepared, err := owner.changes.PrepareInterruptedPostgresReplicationWALUndo(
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
			WALUndoGrant: &prepared.Grant, Revision: committed, Evidence: prepared.Evidence,
		},
	)
}

func confirmInterruptedPostgresWALUndoScope(scope native.InterruptedPostgresReplicationWALUndo,
	request *agentpb.BackingChangePostgresReplicationBridgeRetirementRequest,
) error {
	delivery, err := encodeInterruptedPostgresWALUndoDelivery(scope)
	if err != nil {
		return err
	}
	if !proto.Equal(delivery.GetScope(), request.GetScope()) {
		return errs.New(errs.KindStateConflict, "PostgreSQL interrupted WAL undo scope changed")
	}
	return nil
}
