package backingservices

import (
	"context"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/infra/etcd/agentregistration"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

func (owner *InstanceRestoreWork) PrepareInterruptedManagedPostgresRollbackShutdownTakeover(ctx context.Context,
	view workqueue.ResumeView, authorization agentregistration.WorkAuthorization,
) (*agentpb.BackingChangeManagedPostgresRollbackShutdownTakeoverDelivery, error) {
	if view.CurrentExecutor || view.Checkpoint.Record != nil || view.Attempt.Attempt.StartedAt == nil {
		return nil, nil
	}
	ref := backingChangeAttemptRef(view.Attempt.Attempt)
	mode, err := owner.changes.ReadPostgresRollbackMode(ctx, ref, view.Work.ReadRevision)
	if err != nil || mode != change.Managed {
		return nil, err
	}
	retained, err := authorization.ForReceipt(ref.Executor)
	if err != nil {
		return nil, err
	}
	view, err = retained.ReadResult(ctx, owner.queue, ref.TaskID, ref.WorkID, ref.AttemptID)
	if err != nil || view.Attempt.Attempt.FinishedAt != nil || view.Checkpoint.Record != nil {
		return nil, err
	}
	guards, err := authorization.Conditions()
	if err != nil {
		return nil, err
	}
	prepared, err := owner.changes.PrepareManagedPostgresRollbackShutdownTakeover(
		ctx,
		view,
		authorization.Identity(),
		time.Now().UTC(),
	)
	if err != nil || prepared.Attempt.ID == "" {
		return nil, err
	}
	revision, err := owner.commitInstanceCheckpoint(
		ctx,
		prepared.Change,
		guards,
		prepared.Scope.DisabledRevision,
		prepared.ReplayRevision,
	)
	if err != nil {
		return nil, err
	}
	prepared.Scope.Recovery.Revision = revision
	return executionplan.EncodeManagedPostgresRollbackShutdownTakeoverDelivery(
		prepared.Attempt,
		prepared.Assignment,
		prepared.Admission,
		prepared.Scope,
	)
}

func (owner *InstanceRestoreWork) ManagedPostgresRollbackShutdownTakeoverDispatch(
	ctx context.Context,
	authorization agentregistration.WorkAuthorization,
	request *agentpb.BackingChangeManagedPostgresRollbackShutdownTakeoverRequest,
) (*agentpb.BackingChangeManagedPostgresRollbackShutdownTakeoverAck, error) {
	claimed, scope, err := executionplan.OpenManagedPostgresRollbackShutdownTakeoverRequest(
		request,
		authorization.Identity(),
	)
	if err != nil {
		return nil, err
	}
	retained, err := authorization.ForReceipt(claimed.Executor)
	if err != nil {
		return nil, err
	}
	view, err := owner.readManagedPostgresRollbackRecoveryResult(ctx, retained, claimed)
	if err != nil {
		return nil, err
	}
	guards, err := authorization.Conditions()
	if err != nil {
		return nil, err
	}
	prepared, err := owner.changes.PrepareManagedPostgresRollbackShutdownTakeoverDispatch(
		ctx,
		view,
		scope,
		time.Now().UTC(),
	)
	if err != nil {
		return nil, err
	}
	revision, err := owner.commitInstanceCheckpoint(
		ctx,
		prepared.Change,
		guards,
		scope.Recovery.Revision,
		prepared.ReplayRevision,
	)
	if err != nil {
		return nil, err
	}
	next, err := owner.PrepareInterruptedManagedPostgresRollbackFencedDelivery(ctx, view, authorization)
	if err != nil {
		return nil, err
	}
	defer executionplan.ClearManagedPostgresRollbackFencedRecoveryDelivery(next)
	return executionplan.EncodeManagedPostgresRollbackShutdownTakeoverAck(
		request,
		revision,
		prepared.ReplayRevision == 0,
		next,
	)
}
