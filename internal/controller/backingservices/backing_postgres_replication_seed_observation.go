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

func (owner *InstanceRestoreWork) prepareInterruptedPostgresSeedObservationDelivery(ctx context.Context,
	ref native.AttemptRef, revision int64, actor workexecution.Identity, session []keyvalue.Condition, now time.Time,
) (*agentpb.BackingChangePostgresReplicationBridgeRetirementDelivery, error) {
	removal, removalErr := owner.changes.ReadInterruptedPostgresReplicationAdmittedSeedRemoval(
		ctx,
		ref,
		revision,
		actor,
		now,
	)
	if removalErr == nil {
		if removal.RemovedRevision != 0 {
			return nil, nil
		}
		if _, err := owner.commitPostgresPreparationRecoveryCheckpoint(ctx, ref, actor, workqueue.Change{Conditions: removal.Conditions}, session, 0, 0); err != nil {
			return nil, err
		}
		return encodeInterruptedPostgresAdmittedSeedRemovalDelivery(removal, actor)
	}
	if kind, _ := errs.KindOf(removalErr); kind != errs.KindStateConflict {
		return nil, removalErr
	}
	stop, stopErr := owner.changes.ReadInterruptedPostgresReplicationSeedStop(ctx, ref, revision, actor, now)
	if stopErr == nil {
		if stop.StoppedRevision != 0 {
			return nil, nil
		}
		if _, err := owner.commitPostgresPreparationRecoveryCheckpoint(ctx, ref, actor, workqueue.Change{Conditions: stop.Conditions}, session, 0, 0); err != nil {
			return nil, err
		}
		return encodeInterruptedPostgresSeedStopDelivery(stop, actor)
	}
	if kind, _ := errs.KindOf(stopErr); kind != errs.KindStateConflict {
		return nil, stopErr
	}
	scope, err := owner.changes.ReadInterruptedPostgresReplicationSeed(ctx, ref, revision, actor, now)
	if kind, _ := errs.KindOf(err); kind == errs.KindStateConflict {
		return nil, nil
	}
	if err != nil || scope.ObservationRevision > 0 || scope.StopClaimed || scope.RemovalClaimed {
		return nil, err
	}
	if _, err := owner.commitPostgresPreparationRecoveryCheckpoint(ctx, ref, actor, workqueue.Change{Conditions: scope.Conditions}, session, 0, 0); err != nil {
		return nil, err
	}
	return encodeInterruptedPostgresSeedObservationDelivery(scope, actor)
}

func encodeInterruptedPostgresSeedObservationDelivery(
	scope native.InterruptedPostgresReplicationSeed,
	actor workexecution.Identity,
) (*agentpb.BackingChangePostgresReplicationBridgeRetirementDelivery, error) {
	return executionplan.EncodePostgresReplicationBridgeRetirementDelivery(
		interruptedPostgresSeedRecoveryScope(scope, actor),
	)
}

func interruptedPostgresSeedRecoveryScope(scope native.InterruptedPostgresReplicationSeed, actor workexecution.Identity,
) executionplan.PostgresReplicationBridgeRetirementScope {
	wire := interruptedPostgresSlotRecoveryScope(scope.InterruptedPostgresReplicationSlot, actor)
	wire.SeedRecovery = &executionplan.PostgresReplicationSeedRecovery{Launch: scope.Launch,
		LaunchRevision: scope.LaunchRevision, LaunchRecordedAt: scope.LaunchRecordedAt, LaunchEvidence: scope.LaunchEvidence,
		SeedReceiptRevision: scope.SeedReceiptRevision, SeedReceiptEvidence: scope.SeedReceiptEvidence}
	return wire
}

func (owner *InstanceRestoreWork) recordInterruptedPostgresSeedObservation(
	ctx context.Context,
	actor workexecution.Identity,
	session []keyvalue.Condition,
	request *agentpb.BackingChangePostgresReplicationBridgeRetirementRequest,
) (*agentpb.BackingChangePostgresReplicationBridgeRetirementReply, error) {
	claimed, observed, err := executionplan.DecodePostgresReplicationSeedObservationRequest(request, actor)
	if err != nil {
		return nil, err
	}
	forward := claimed.Forward
	view, err := owner.queue.ReadResume(ctx, forward.TaskID, forward.WorkItemID, forward.ID, forward.Executor)
	if err != nil {
		return nil, err
	}
	ref, revision, now := backingChangeAttemptRef(forward), view.Work.ReadRevision, time.Now().UTC()
	scope, err := owner.changes.ReadInterruptedPostgresReplicationSeed(ctx, ref, revision, actor, now)
	if err != nil {
		return nil, err
	}
	delivery, err := encodeInterruptedPostgresSeedObservationDelivery(scope, actor)
	if err != nil {
		return nil, err
	}
	if !proto.Equal(delivery.GetScope(), request.GetScope()) {
		return nil, errs.New(errs.KindStateConflict, "PostgreSQL interrupted seed observation scope changed")
	}
	prepared, err := owner.changes.PrepareInterruptedPostgresReplicationSeedObservation(
		ctx,
		ref,
		revision,
		actor,
		observed,
		now,
	)
	if err != nil {
		return nil, err
	}
	committed, err := owner.commitPostgresPreparationRecoveryCheckpoint(ctx, ref, actor, prepared.Change, session,
		max(scope.LaunchRevision, scope.SeedReceiptRevision), prepared.ReplayRevision)
	if err != nil {
		return nil, err
	}
	return executionplan.EncodePostgresReplicationBridgeRetirementReply(
		request,
		executionplan.PostgresReplicationBridgeRetirementResult{
			SeedObservation: &prepared.Observation, Revision: committed, Evidence: prepared.Evidence,
		},
	)
}
