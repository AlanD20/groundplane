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

func encodeInterruptedPostgresProtectedSourceReloadDelivery(
	scope native.InterruptedPostgresReplicationProtectedSourceReload,
	actor workexecution.Identity,
) (*agentpb.BackingChangePostgresReplicationBridgeRetirementDelivery, error) {
	return executionplan.EncodePostgresReplicationBridgeRetirementDelivery(
		interruptedPostgresProtectedSourceReloadScope(scope, actor),
	)
}

func interruptedPostgresProtectedSourceReloadScope(scope native.InterruptedPostgresReplicationProtectedSourceReload,
	actor workexecution.Identity,
) executionplan.PostgresReplicationBridgeRetirementScope {
	wire := interruptedPostgresProtectedSourceSQLRecoveryScope(
		scope.InterruptedPostgresReplicationProtectedSourceSQL,
		actor,
	)
	observation, revision, evidence := scope.SQLObservation, scope.SQLObservationRevision, scope.SQLObservationEvidence
	if scope.Reload.Revision != 0 {
		observation, revision, evidence = scope.Reload.Observation, scope.Reload.ObservationRevision, scope.Reload.ObservationEvidence
	}
	wire.ProtectedSourceRecovery.SQLRecovery.Reload = &executionplan.PostgresReplicationProtectedSourceReload{
		Observation: observation, Revision: revision, Evidence: evidence,
	}
	return wire
}

func (owner *InstanceRestoreWork) continueInterruptedPostgresProtectedSourceReload(
	ctx context.Context,
	actor workexecution.Identity,
	session []keyvalue.Condition,
	request *agentpb.BackingChangePostgresReplicationBridgeRetirementRequest,
) (*agentpb.BackingChangePostgresReplicationBridgeRetirementReply, error) {
	claimed, reloaded, err := executionplan.DecodePostgresReplicationProtectedSourceReloadRequest(request, actor)
	if err != nil {
		return nil, err
	}
	forward := claimed.Forward
	view, err := owner.queue.ReadResume(ctx, forward.TaskID, forward.WorkItemID, forward.ID, forward.Executor)
	if err != nil {
		return nil, err
	}
	ref, revision, now := backingChangeAttemptRef(forward), view.Work.ReadRevision, time.Now().UTC()
	scope, err := owner.changes.ReadInterruptedPostgresReplicationProtectedSourceReload(ctx, ref, revision, actor, now)
	if err != nil {
		return nil, err
	}
	delivery, err := encodeInterruptedPostgresProtectedSourceReloadDelivery(scope, actor)
	if err != nil {
		return nil, err
	}
	if !proto.Equal(delivery.GetScope(), request.GetScope()) {
		return nil, errs.New(errs.KindStateConflict, "PostgreSQL interrupted protected-source reload scope changed")
	}
	if reloaded != nil {
		prepared, err := owner.changes.PrepareInterruptedPostgresReplicationProtectedSourceReloaded(
			ctx,
			ref,
			revision,
			actor,
			*reloaded,
			now,
		)
		if err != nil {
			return nil, err
		}
		committed, err := owner.commitPostgresPreparationRecoveryCheckpoint(
			ctx, ref, actor,
			prepared.Change,
			session,
			reloaded.GrantRevision,
			prepared.ReplayRevision,
		)
		if err != nil {
			return nil, err
		}
		return executionplan.EncodePostgresReplicationBridgeRetirementReply(
			request,
			executionplan.PostgresReplicationBridgeRetirementResult{
				ProtectedSourceReloaded: &prepared.Reloaded, Revision: committed, Evidence: prepared.Evidence,
			},
		)
	}
	observation := claimed.ProtectedSourceRecovery.SQLRecovery.Reload.Revision
	prepared, err := owner.changes.PrepareInterruptedPostgresReplicationProtectedSourceReload(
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
			ProtectedSourceReloadGrant: &prepared.Grant, Revision: committed, Evidence: prepared.Evidence,
		},
	)
}
