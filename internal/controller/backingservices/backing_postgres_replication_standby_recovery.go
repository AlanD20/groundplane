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

func (owner *InstanceRestoreWork) prepareInterruptedPostgresStandbyRecoveryDelivery(ctx context.Context,
	ref native.AttemptRef, revision int64, actor workexecution.Identity, session []keyvalue.Condition, now time.Time,
) (*agentpb.BackingChangePostgresReplicationBridgeRetirementDelivery, error) {
	removal, err := owner.changes.ReadInterruptedPostgresReplicationStandbyRemoval(ctx, ref, revision, actor, now)
	if err == nil {
		if removal.RemovedRevision != 0 {
			return owner.prepareInterruptedPostgresStandbyAccessRetirementDelivery(
				ctx,
				ref,
				revision,
				actor,
				session,
				now,
			)
		}
		if _, err := owner.changes.CommitInterruptedPostgresReplicationStandbyCheckpoint(ctx, ref, actor, workqueue.Change{Conditions: removal.Conditions}, session, 0, 0); err != nil {
			return nil, err
		}
		var priorRevision int64
		if removal.RemovalGrant.Revision != 0 && !now.Before(removal.RemovalGrant.ExpiresAt) {
			priorRevision = removal.RemovalGrant.Revision
		}
		return encodeInterruptedPostgresStandbyRemovalDelivery(removal, actor, priorRevision)
	}
	if kind, _ := errs.KindOf(err); kind != errs.KindStateConflict {
		return nil, err
	}
	stop, err := owner.changes.ReadInterruptedPostgresReplicationStandbyStop(ctx, ref, revision, actor, now)
	if err == nil {
		if stop.StoppedRevision != 0 {
			return nil, nil
		}
		if _, err := owner.changes.CommitInterruptedPostgresReplicationStandbyCheckpoint(ctx, ref, actor, workqueue.Change{Conditions: stop.Conditions}, session, 0, 0); err != nil {
			return nil, err
		}
		var priorRevision int64
		if stop.StopGrant.Revision != 0 && !now.Before(stop.StopGrant.ExpiresAt) {
			priorRevision = stop.StopGrant.Revision
		}
		return encodeInterruptedPostgresStandbyStopDelivery(stop, actor, priorRevision)
	}
	if kind, _ := errs.KindOf(err); kind != errs.KindStateConflict {
		return nil, err
	}
	scope, err := owner.changes.ReadInterruptedPostgresReplicationStandby(ctx, ref, revision, actor, now)
	if kind, _ := errs.KindOf(err); kind == errs.KindStateConflict {
		return owner.prepareInterruptedPostgresSlotRecoveryDelivery(ctx, ref, revision, actor, session, now)
	}
	if err != nil || scope.RecoveryObservationRevision != 0 || scope.StandbyStopClaimed || scope.StandbyRemovalClaimed {
		return nil, err
	}
	if _, err := owner.changes.CommitInterruptedPostgresReplicationStandbyCheckpoint(ctx, ref, actor, workqueue.Change{Conditions: scope.Conditions}, session, 0, 0); err != nil {
		return nil, err
	}
	return encodeInterruptedPostgresStandbyRecoveryDelivery(scope, actor)
}

func encodeInterruptedPostgresStandbyRecoveryDelivery(
	scope native.InterruptedPostgresReplicationStandby,
	actor workexecution.Identity,
) (*agentpb.BackingChangePostgresReplicationBridgeRetirementDelivery, error) {
	wire := interruptedPostgresStandbyRecoveryScope(scope, actor)
	return executionplan.EncodePostgresReplicationBridgeRetirementDelivery(wire)
}

func interruptedPostgresStandbyRecoveryScope(
	scope native.InterruptedPostgresReplicationStandby,
	actor workexecution.Identity,
) executionplan.PostgresReplicationBridgeRetirementScope {
	wire := interruptedPostgresProtectedSourceRecoveryScope(scope.InterruptedPostgresReplicationProtectedSource, actor)
	wire.ProtectedSourceRecovery.Standby = &executionplan.PostgresReplicationStandbyRecovery{
		Create: scope.Create, CreateEvidence: scope.CreateEvidence,
		Created: scope.Created, CreatedRevision: scope.CreatedRevision, CreatedEvidence: scope.CreatedEvidence,
		CreatedRecordedAt: scope.CreatedRecordedAt, Preparation: scope.Preparation,
		Launch: scope.Launch, LaunchRevision: scope.LaunchRevision, LaunchEvidence: scope.LaunchEvidence,
		LaunchRecordedAt: scope.LaunchRecordedAt, LaunchExpiresAt: scope.LaunchExpiresAt,
		Startup: scope.Startup, StartupRevision: scope.StartupRevision, StartupEvidence: scope.StartupEvidence,
		StartupRecordedAt: scope.StartupRecordedAt,
	}
	return wire
}

func (owner *InstanceRestoreWork) recordInterruptedPostgresStandbyRecovery(
	ctx context.Context,
	actor workexecution.Identity,
	session []keyvalue.Condition,
	request *agentpb.BackingChangePostgresReplicationBridgeRetirementRequest,
) (*agentpb.BackingChangePostgresReplicationBridgeRetirementReply, error) {
	claimed, observed, err := executionplan.DecodePostgresReplicationStandbyRecoveryRequest(request, actor)
	if err != nil {
		return nil, err
	}
	forward := claimed.Forward
	view, err := owner.queue.ReadResume(ctx, forward.TaskID, forward.WorkItemID, forward.ID, forward.Executor)
	if err != nil {
		return nil, err
	}
	ref, revision, now := backingChangeAttemptRef(forward), view.Work.ReadRevision, time.Now().UTC()
	scope, err := owner.changes.ReadInterruptedPostgresReplicationStandby(ctx, ref, revision, actor, now)
	if err != nil {
		return nil, err
	}
	delivery, err := encodeInterruptedPostgresStandbyRecoveryDelivery(scope, actor)
	if err != nil {
		return nil, err
	}
	if !proto.Equal(delivery.GetScope(), request.GetScope()) {
		return nil, errs.New(errs.KindStateConflict, "PostgreSQL interrupted standby recovery scope changed")
	}
	prepared, err := owner.changes.PrepareInterruptedPostgresReplicationStandbyObservation(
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
	committed, err := owner.changes.CommitInterruptedPostgresReplicationStandbyCheckpoint(
		ctx, ref, actor,
		prepared.Change,
		session,
		max(
			scope.Create.Revision,
			scope.CreatedRevision,
			scope.LaunchRevision,
			scope.StartupRevision,
		),
		prepared.ReplayRevision,
	)
	if err != nil {
		return nil, err
	}
	return executionplan.EncodePostgresReplicationBridgeRetirementReply(
		request,
		executionplan.PostgresReplicationBridgeRetirementResult{
			StandbyObservation: &prepared.Observation, Revision: committed, Evidence: prepared.Evidence,
		},
	)
}
