package backingservices

import (
	"context"
	"time"

	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	native "github.com/AlanD20/groundplane/internal/infra/etcd/backingchange"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

func (owner *InstanceRestoreWork) prepareInterruptedPostgresAdmittedSeedStageDelivery(ctx context.Context,
	ref native.AttemptRef, revision int64, actor workexecution.Identity, session []keyvalue.Condition, now time.Time,
) (*agentpb.BackingChangePostgresReplicationBridgeRetirementDelivery, error) {
	scope, err := owner.changes.ReadInterruptedPostgresReplicationAdmittedSeedStage(ctx, ref, revision, actor, now)
	if kind, _ := errs.KindOf(err); kind == errs.KindStateConflict {
		return nil, nil
	}
	if err != nil || scope.RetiredRevision != 0 {
		return nil, err
	}
	if _, err := owner.commitPostgresPreparationRecoveryCheckpoint(ctx, ref, actor, workqueue.Change{Conditions: scope.Conditions}, session, 0, 0); err != nil {
		return nil, err
	}
	return encodeInterruptedPostgresAdmittedSeedStageDelivery(scope, actor)
}

func encodeInterruptedPostgresAdmittedSeedStageDelivery(scope native.InterruptedPostgresReplicationAdmittedSeedStage,
	actor workexecution.Identity,
) (*agentpb.BackingChangePostgresReplicationBridgeRetirementDelivery, error) {
	wire := interruptedPostgresSeedRecoveryScope(scope.InterruptedPostgresReplicationSeed, actor)
	wire.SeedHelperRetiredRevision = 0
	wire.SeedRecovery.StageHelperRemovedRevision = scope.SeedHelperRetiredRevision
	wire.SeedRecovery.StageSlotAbsenceRevision = scope.SlotAbsenceRevision
	return executionplan.EncodePostgresReplicationBridgeRetirementDelivery(wire)
}

func (owner *InstanceRestoreWork) continueInterruptedPostgresAdmittedSeedStage(
	ctx context.Context,
	actor workexecution.Identity,
	session []keyvalue.Condition,
	request *agentpb.BackingChangePostgresReplicationBridgeRetirementRequest,
) (*agentpb.BackingChangePostgresReplicationBridgeRetirementReply, error) {
	claimed, before, retired, err := executionplan.DecodePostgresReplicationAdmittedSeedStageRequest(request, actor)
	if err != nil {
		return nil, err
	}
	forward := claimed.Forward
	view, err := owner.queue.ReadResume(ctx, forward.TaskID, forward.WorkItemID, forward.ID, forward.Executor)
	if err != nil {
		return nil, err
	}
	ref, revision, now := backingChangeAttemptRef(forward), view.Work.ReadRevision, time.Now().UTC()
	scope, err := owner.changes.ReadInterruptedPostgresReplicationAdmittedSeedStage(ctx, ref, revision, actor, now)
	if err != nil {
		return nil, err
	}
	delivery, err := encodeInterruptedPostgresAdmittedSeedStageDelivery(scope, actor)
	if err != nil {
		return nil, err
	}
	if !proto.Equal(delivery.GetScope(), request.GetScope()) {
		return nil, errs.New(errs.KindStateConflict, "PostgreSQL interrupted admitted seed stage scope changed")
	}
	if retired != nil {
		prepared, err := owner.changes.PrepareInterruptedPostgresReplicationAdmittedSeedStageRetired(
			ctx,
			ref,
			revision,
			actor,
			*retired,
			now,
		)
		if err != nil {
			return nil, err
		}
		committed, err := owner.commitPostgresPreparationRecoveryCheckpoint(
			ctx, ref, actor,
			prepared.Change,
			session,
			retired.GrantRevision,
			prepared.ReplayRevision,
		)
		if err != nil {
			return nil, err
		}
		return executionplan.EncodePostgresReplicationBridgeRetirementReply(
			request,
			executionplan.PostgresReplicationBridgeRetirementResult{
				AdmittedSeedStageRetired: &prepared.Retired, Revision: committed, Evidence: prepared.Evidence,
			},
		)
	}
	prepared, err := owner.changes.PrepareInterruptedPostgresReplicationAdmittedSeedStage(
		ctx,
		ref,
		revision,
		actor,
		before,
		now,
	)
	if err != nil {
		return nil, err
	}
	committed, err := owner.commitPostgresPreparationRecoveryCheckpoint(
		ctx, ref, actor,
		prepared.Change,
		session,
		scope.SlotAbsenceRevision,
		prepared.ReplayRevision,
	)
	if err != nil {
		return nil, err
	}
	var result executionplan.PostgresReplicationBridgeRetirementResult
	if !prepared.Absent {
		prepared.Grant.Revision = committed
		result.AdmittedSeedStageGrant, result.Revision, result.Evidence = &prepared.Grant, committed, prepared.GrantEvidence
	}
	return executionplan.EncodePostgresReplicationBridgeRetirementReply(request, result)
}
