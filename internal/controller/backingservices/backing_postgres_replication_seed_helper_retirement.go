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

func encodeInterruptedPostgresSeedHelperRetirement(
	scope native.InterruptedPostgresReplicationSlot,
	actor workexecution.Identity,
) (*agentpb.BackingChangePostgresReplicationBridgeRetirementDelivery, error) {
	wire := interruptedPostgresSlotRecoveryScope(scope, actor)
	wire.SeedHelperRetiredRevision = 0
	wire.SeedHelperSlotReceiptEvidence = scope.ReceiptEvidence
	return executionplan.EncodePostgresReplicationBridgeRetirementDelivery(wire)
}

func (owner *InstanceRestoreWork) continueInterruptedPostgresSeedHelperRetirement(
	ctx context.Context,
	actor workexecution.Identity,
	session []keyvalue.Condition,
	request *agentpb.BackingChangePostgresReplicationBridgeRetirementRequest,
) (*agentpb.BackingChangePostgresReplicationBridgeRetirementReply, error) {
	claimed, before, retired, err := executionplan.DecodePostgresReplicationSeedHelperRetirementRequest(request, actor)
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
	delivery, err := encodeInterruptedPostgresSeedHelperRetirement(scope, actor)
	if err != nil {
		return nil, err
	}
	if !proto.Equal(delivery.GetScope(), request.GetScope()) {
		return nil, errs.New(errs.KindStateConflict, "PostgreSQL interrupted seed helper retirement scope changed")
	}
	var prepared native.PreparedInterruptedPostgresReplicationSeedHelperRetirement
	floor := scope.ReceiptRevision
	if retired == nil {
		prepared, err = owner.changes.PrepareInterruptedPostgresReplicationSeedHelperRetirement(
			ctx,
			ref,
			revision,
			actor,
			floor,
			before,
			now,
		)
	} else {
		prepared, err = owner.changes.PrepareInterruptedPostgresReplicationSeedHelperRetired(ctx, ref, revision, actor, floor,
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
	if !prepared.Absent {
		result.SeedHelperGrant, result.Revision = &prepared.Grant, committed
		if retired == nil {
			prepared.Grant.Revision = committed
		} else {
			result.SeedHelperRetired, result.Evidence = &prepared.Retired, prepared.Evidence
		}
	}
	return executionplan.EncodePostgresReplicationBridgeRetirementReply(request, result)
}
