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

func encodeInterruptedPostgresAdmittedSeedRemovalDelivery(
	scope native.InterruptedPostgresReplicationAdmittedSeedRemoval,
	actor workexecution.Identity,
) (*agentpb.BackingChangePostgresReplicationBridgeRetirementDelivery, error) {
	wire := interruptedPostgresSeedRecoveryScope(scope.InterruptedPostgresReplicationSeed, actor)
	wire.SeedRecovery.RemovalCustodyRevision = scope.CustodyRevision
	return executionplan.EncodePostgresReplicationBridgeRetirementDelivery(wire)
}

func (owner *InstanceRestoreWork) continueInterruptedPostgresAdmittedSeedRemoval(
	ctx context.Context,
	actor workexecution.Identity,
	session []keyvalue.Condition,
	request *agentpb.BackingChangePostgresReplicationBridgeRetirementRequest,
) (*agentpb.BackingChangePostgresReplicationBridgeRetirementReply, error) {
	claimed, removed, err := executionplan.DecodePostgresReplicationAdmittedSeedRemovalRequest(request, actor)
	if err != nil {
		return nil, err
	}
	forward := claimed.Forward
	view, err := owner.queue.ReadResume(ctx, forward.TaskID, forward.WorkItemID, forward.ID, forward.Executor)
	if err != nil {
		return nil, err
	}
	ref, revision, now := backingChangeAttemptRef(forward), view.Work.ReadRevision, time.Now().UTC()
	scope, err := owner.changes.ReadInterruptedPostgresReplicationAdmittedSeedRemoval(ctx, ref, revision, actor, now)
	if err != nil {
		return nil, err
	}
	delivery, err := encodeInterruptedPostgresAdmittedSeedRemovalDelivery(scope, actor)
	if err != nil {
		return nil, err
	}
	if !proto.Equal(delivery.GetScope(), request.GetScope()) {
		return nil, errs.New(errs.KindStateConflict, "PostgreSQL interrupted seed removal scope changed")
	}
	if removed != nil {
		prepared, err := owner.changes.PrepareInterruptedPostgresReplicationAdmittedSeedRemoved(
			ctx,
			ref,
			revision,
			actor,
			*removed,
			now,
		)
		if err != nil {
			return nil, err
		}
		committed, err := owner.commitPostgresPreparationRecoveryCheckpoint(
			ctx, ref, actor,
			prepared.Change,
			session,
			removed.GrantRevision,
			prepared.ReplayRevision,
		)
		if err != nil {
			return nil, err
		}
		return executionplan.EncodePostgresReplicationBridgeRetirementReply(
			request,
			executionplan.PostgresReplicationBridgeRetirementResult{
				SeedRemoved: &prepared.Removed, Revision: committed, Evidence: prepared.Evidence,
			},
		)
	}
	custody := claimed.SeedRecovery.RemovalCustodyRevision
	prepared, err := owner.changes.PrepareInterruptedPostgresReplicationAdmittedSeedRemoval(
		ctx,
		ref,
		revision,
		actor,
		custody,
		now,
	)
	if err != nil {
		return nil, err
	}
	committed, err := owner.commitPostgresPreparationRecoveryCheckpoint(
		ctx, ref, actor,
		prepared.Change,
		session,
		custody,
		prepared.ReplayRevision,
	)
	if err != nil {
		return nil, err
	}
	prepared.Grant.Revision = committed
	return executionplan.EncodePostgresReplicationBridgeRetirementReply(
		request,
		executionplan.PostgresReplicationBridgeRetirementResult{
			SeedRemovalGrant: &prepared.Grant, Revision: committed, Evidence: prepared.GrantEvidence,
		},
	)
}
