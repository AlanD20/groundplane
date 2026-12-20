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

func (owner *InstanceRestoreWork) continueInterruptedPostgresSlotRetirement(
	ctx context.Context,
	actor workexecution.Identity,
	session []keyvalue.Condition,
	request *agentpb.BackingChangePostgresReplicationBridgeRetirementRequest,
) (*agentpb.BackingChangePostgresReplicationBridgeRetirementReply, error) {
	claimed, before, retired, err := executionplan.DecodePostgresReplicationSlotRetirementRequest(request, actor)
	if err != nil {
		return nil, err
	}
	forward := claimed.Forward
	view, err := owner.queue.ReadResume(ctx, forward.TaskID, forward.WorkItemID, forward.ID, forward.Executor)
	if err != nil {
		return nil, err
	}
	ref, revision, now := backingChangeAttemptRef(forward), view.Work.ReadRevision, time.Now().UTC()
	scope, err := owner.changes.ReadInterruptedPostgresReplicationSlot(ctx, ref, revision, actor, now)
	if err != nil {
		return nil, err
	}
	delivery, err := encodeInterruptedPostgresSlotRecovery(scope, actor, true)
	if err != nil {
		return nil, err
	}
	if !proto.Equal(delivery.GetScope(), request.GetScope()) {
		return nil, errs.New(errs.KindStateConflict, "PostgreSQL interrupted slot retirement scope changed")
	}
	var prepared native.PreparedInterruptedPostgresReplicationSlotRetirement
	floor := scope.ObservationRevision
	if retired == nil {
		prepared, err = owner.changes.PrepareInterruptedPostgresReplicationSlotRetirement(
			ctx,
			ref,
			revision,
			actor,
			floor,
			before,
			now,
		)
	} else {
		prepared, err = owner.changes.PrepareInterruptedPostgresReplicationSlotRetired(ctx, ref, revision, actor, floor,
			retired.GrantRevision, retired, now)
		floor = retired.GrantRevision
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
	if !prepared.Absent && !prepared.NoDropRequired {
		result.SlotRetirementGrant, result.Revision = &prepared.Grant, committed
		if retired == nil {
			prepared.Grant.Revision = committed
		} else {
			result.SlotRetired, result.Evidence = &prepared.Retired, prepared.Evidence
		}
	}
	return executionplan.EncodePostgresReplicationBridgeRetirementReply(request, result)
}
