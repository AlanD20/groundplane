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

func (owner *InstanceRestoreWork) prepareInterruptedPostgresProtectedSourceSQLRecoveryDelivery(ctx context.Context,
	ref native.AttemptRef, revision int64, actor workexecution.Identity, session []keyvalue.Condition, now time.Time,
) (*agentpb.BackingChangePostgresReplicationBridgeRetirementDelivery, error) {
	reload, err := owner.changes.ReadInterruptedPostgresReplicationProtectedSourceReload(ctx, ref, revision, actor, now)
	if err == nil {
		if reload.ReloadedRevision != 0 {
			return owner.prepareInterruptedPostgresProtectedSourceRoleRetirementDelivery(
				ctx,
				ref,
				revision,
				actor,
				session,
				now,
			)
		}
		if reload.Reload.Revision != 0 && reload.Reload.Actor != actor && now.Before(reload.Reload.ExpiresAt) {
			return nil, nil
		}
		if reload.Reload.Revision != 0 &&
			(!now.Before(reload.Reload.ExpiresAt) || reload.ReloadRetryPriorRevision != 0) {
			return owner.prepareInterruptedPostgresProtectedSourceReloadRecoveryDelivery(
				ctx,
				ref,
				revision,
				actor,
				session,
				reload,
				now,
			)
		}
		if _, err := owner.commitPostgresPreparationRecoveryCheckpoint(ctx, ref, actor, workqueue.Change{Conditions: reload.Conditions}, session, 0, 0); err != nil {
			return nil, err
		}
		return encodeInterruptedPostgresProtectedSourceReloadDelivery(reload, actor)
	}
	if kind, _ := errs.KindOf(err); kind != errs.KindStateConflict {
		return nil, err
	}
	scope, err := owner.changes.ReadInterruptedPostgresReplicationProtectedSourceSQL(ctx, ref, revision, actor, now)
	if kind, _ := errs.KindOf(err); kind == errs.KindStateConflict {
		return nil, nil
	}
	if err != nil || scope.SQLObservationRevision != 0 {
		return nil, err
	}
	if _, err := owner.commitPostgresPreparationRecoveryCheckpoint(ctx, ref, actor, workqueue.Change{Conditions: scope.Conditions}, session, 0, 0); err != nil {
		return nil, err
	}
	return encodeInterruptedPostgresProtectedSourceSQLRecoveryDelivery(scope, actor)
}

func encodeInterruptedPostgresProtectedSourceSQLRecoveryDelivery(
	scope native.InterruptedPostgresReplicationProtectedSourceSQL,
	actor workexecution.Identity,
) (*agentpb.BackingChangePostgresReplicationBridgeRetirementDelivery, error) {
	return executionplan.EncodePostgresReplicationBridgeRetirementDelivery(
		interruptedPostgresProtectedSourceSQLRecoveryScope(scope, actor),
	)
}

func interruptedPostgresProtectedSourceSQLRecoveryScope(
	scope native.InterruptedPostgresReplicationProtectedSourceSQL,
	actor workexecution.Identity,
) executionplan.PostgresReplicationBridgeRetirementScope {
	wire := interruptedPostgresProtectedSourceUndoScope(scope.InterruptedPostgresReplicationProtectedSourceUndo, actor)
	sql := &executionplan.PostgresReplicationProtectedSourceSQLRecovery{
		Undo: scope.Undo, Restored: scope.FilesRestored, RestoredRevision: scope.FilesRestoredRevision,
		RestoredEvidence: scope.FilesRestoredEvidence,
	}
	if scope.Continuation.Revision != 0 {
		sql.Continuation = &scope.Continuation
	}
	wire.ProtectedSourceRecovery.SQLRecovery = sql
	return wire
}

func (owner *InstanceRestoreWork) recordInterruptedPostgresProtectedSourceSQLRecovery(
	ctx context.Context,
	actor workexecution.Identity,
	session []keyvalue.Condition,
	request *agentpb.BackingChangePostgresReplicationBridgeRetirementRequest,
) (*agentpb.BackingChangePostgresReplicationBridgeRetirementReply, error) {
	claimed, observed, err := executionplan.DecodePostgresReplicationProtectedSourceSQLRecoveryRequest(request, actor)
	if err != nil {
		return nil, err
	}
	forward := claimed.Forward
	view, err := owner.queue.ReadResume(ctx, forward.TaskID, forward.WorkItemID, forward.ID, forward.Executor)
	if err != nil {
		return nil, err
	}
	ref, revision, now := backingChangeAttemptRef(forward), view.Work.ReadRevision, time.Now().UTC()
	scope, err := owner.changes.ReadInterruptedPostgresReplicationProtectedSourceSQL(ctx, ref, revision, actor, now)
	if err != nil {
		return nil, err
	}
	delivery, err := encodeInterruptedPostgresProtectedSourceSQLRecoveryDelivery(scope, actor)
	if err != nil {
		return nil, err
	}
	if !proto.Equal(delivery.GetScope(), request.GetScope()) {
		return nil, errs.New(
			errs.KindStateConflict,
			"PostgreSQL interrupted protected-source SQL recovery scope changed",
		)
	}
	prepared, err := owner.changes.PrepareInterruptedPostgresReplicationProtectedSourceSQLObservation(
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
		scope.FilesRestoredRevision, prepared.ReplayRevision)
	if err != nil {
		return nil, err
	}
	return executionplan.EncodePostgresReplicationBridgeRetirementReply(
		request,
		executionplan.PostgresReplicationBridgeRetirementResult{
			ProtectedSourceSQLObservation: &prepared.Observation, Revision: committed, Evidence: prepared.Evidence,
		},
	)
}
