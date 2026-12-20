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

func (owner *InstanceRestoreWork) continueInterruptedPostgresBridgeDetach(
	ctx context.Context,
	actor workexecution.Identity,
	session []keyvalue.Condition,
	request *agentpb.BackingChangePostgresReplicationBridgeRetirementRequest,
) (*agentpb.BackingChangePostgresReplicationBridgeRetirementReply, error) {
	claimed, before, detached, err := executionplan.DecodePostgresReplicationBridgeDetachRequest(request, actor)
	if err != nil {
		return nil, err
	}
	forward := claimed.Forward
	view, err := owner.queue.ReadResume(ctx, forward.TaskID, forward.WorkItemID, forward.ID, forward.Executor)
	if err != nil {
		return nil, err
	}
	ref, revision, now := backingChangeAttemptRef(forward), view.Work.ReadRevision, time.Now().UTC()
	scope, err := owner.changes.ReadInterruptedPostgresReplicationBridgeAttach(ctx, ref, revision, actor, now)
	if err != nil {
		return nil, err
	}
	delivery, err := encodeInterruptedPostgresBridgeRetirement(scope.PostgresReplicationBridgeRetirement, actor,
		bridgeAttachRecoverySnapshot(scope), bridgeDetachRecoverySnapshot(scope))
	if err != nil {
		return nil, err
	}
	if !proto.Equal(delivery.GetScope(), request.GetScope()) {
		return nil, errs.New(errs.KindStateConflict, "PostgreSQL bridge detach recovery scope changed")
	}
	var prepared native.PreparedPostgresReplicationBridgeDetach
	floor := scope.ObservationRevision
	if detached == nil {
		prepared, err = owner.changes.PrepareInterruptedPostgresReplicationBridgeDetach(
			ctx,
			ref,
			revision,
			actor,
			floor,
			before,
			now,
		)
	} else {
		prepared, err = owner.changes.PrepareInterruptedPostgresReplicationBridgeDetached(ctx, ref, revision, actor, floor,
			detached.GrantRevision, detached, now)
		floor = detached.GrantRevision
	}
	if err != nil {
		return nil, err
	}
	committed, err := owner.commitPostgresPreparationRecoveryCheckpoint(
		ctx,
		ref,
		actor,
		prepared.Change,
		session,
		floor,
		prepared.ReplayRevision,
	)
	if err != nil {
		return nil, err
	}
	result := executionplan.PostgresReplicationBridgeRetirementResult{}
	if !prepared.Absent {
		result.DetachGrant, result.Revision = &prepared.Grant, committed
		if detached == nil {
			prepared.Grant.Revision = committed
		} else {
			result.Detached, result.Evidence = &prepared.Detached, prepared.Evidence
		}
	}
	return executionplan.EncodePostgresReplicationBridgeRetirementReply(request, result)
}
