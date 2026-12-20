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

func encodeInterruptedPostgresSeedStopDelivery(
	scope native.InterruptedPostgresReplicationSeedStop,
	actor workexecution.Identity,
) (*agentpb.BackingChangePostgresReplicationBridgeRetirementDelivery, error) {
	wire := interruptedPostgresSeedRecoveryScope(scope.InterruptedPostgresReplicationSeed, actor)
	wire.SeedRecovery.StopObservationRevision = scope.ObservationRevision
	if scope.Grant.Revision != 0 {
		wire.SeedRecovery.StopObservationRevision = scope.Grant.ObservationRevision
	}
	return executionplan.EncodePostgresReplicationBridgeRetirementDelivery(wire)
}

func (owner *InstanceRestoreWork) continueInterruptedPostgresSeedStop(ctx context.Context, actor workexecution.Identity,
	session []keyvalue.Condition, request *agentpb.BackingChangePostgresReplicationBridgeRetirementRequest,
) (*agentpb.BackingChangePostgresReplicationBridgeRetirementReply, error) {
	claimed, stopped, err := executionplan.DecodePostgresReplicationSeedStopRequest(request, actor)
	if err != nil {
		return nil, err
	}
	forward := claimed.Forward
	view, err := owner.queue.ReadResume(ctx, forward.TaskID, forward.WorkItemID, forward.ID, forward.Executor)
	if err != nil {
		return nil, err
	}
	ref, revision, now := backingChangeAttemptRef(forward), view.Work.ReadRevision, time.Now().UTC()
	scope, err := owner.changes.ReadInterruptedPostgresReplicationSeedStop(ctx, ref, revision, actor, now)
	if err != nil {
		return nil, err
	}
	delivery, err := encodeInterruptedPostgresSeedStopDelivery(scope, actor)
	if err != nil {
		return nil, err
	}
	if !proto.Equal(delivery.GetScope(), request.GetScope()) {
		return nil, errs.New(errs.KindStateConflict, "PostgreSQL interrupted seed stop scope changed")
	}
	if stopped != nil {
		prepared, err := owner.changes.PrepareInterruptedPostgresReplicationSeedStopped(
			ctx,
			ref,
			revision,
			actor,
			*stopped,
			now,
		)
		if err != nil {
			return nil, err
		}
		committed, err := owner.commitPostgresPreparationRecoveryCheckpoint(
			ctx, ref, actor,
			prepared.Change,
			session,
			stopped.GrantRevision,
			prepared.ReplayRevision,
		)
		if err != nil {
			return nil, err
		}
		return executionplan.EncodePostgresReplicationBridgeRetirementReply(
			request,
			executionplan.PostgresReplicationBridgeRetirementResult{
				SeedStopped: &prepared.Stopped, Revision: committed, Evidence: prepared.Evidence,
			},
		)
	}
	observation := claimed.SeedRecovery.StopObservationRevision
	prepared, err := owner.changes.PrepareInterruptedPostgresReplicationSeedStop(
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
			SeedStopGrant: &prepared.Grant, Revision: committed, Evidence: prepared.GrantEvidence,
		},
	)
}
