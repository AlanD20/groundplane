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

func (owner *InstanceRestoreWork) PrepareInterruptedManagedPostgresRollbackSwitchTakeover(ctx context.Context,
	view workqueue.ResumeView, authorization agentregistration.WorkAuthorization,
) (*agentpb.BackingChangeManagedPostgresRollbackSwitchTakeoverDelivery, error) {
	if view.CurrentExecutor || view.Checkpoint.Record == nil || view.Checkpoint.Record.Sequence != 3 {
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
	if err != nil || view.Attempt.Attempt.FinishedAt != nil || view.Checkpoint.Record == nil ||
		view.Checkpoint.Record.Sequence != 3 {
		return nil, err
	}
	guards, err := authorization.Conditions()
	if err != nil {
		return nil, err
	}
	prepared, err := owner.changes.PrepareManagedPostgresRollbackSwitchTakeover(
		ctx,
		view,
		authorization.Identity(),
		time.Now().UTC(),
	)
	if err != nil || prepared.Attempt.ID == "" {
		return nil, err
	}
	defer clear(prepared.Artifact)
	revision, err := owner.commitInstanceCheckpoint(
		ctx,
		prepared.Change,
		guards,
		prepared.Scope.AnchorRevision,
		prepared.ReplayRevision,
	)
	if err != nil {
		return nil, err
	}
	prepared.Scope.Recovery.Revision = revision
	return executionplan.EncodeManagedPostgresRollbackSwitchTakeoverDelivery(
		prepared.Attempt,
		prepared.Assignment,
		prepared.Scope,
		prepared.Artifact,
	)
}

func (owner *InstanceRestoreWork) ManagedPostgresRollbackSwitchTakeoverDispatch(
	ctx context.Context,
	authorization agentregistration.WorkAuthorization,
	request *agentpb.BackingChangeManagedPostgresRollbackSwitchTakeoverRequest,
) (*agentpb.BackingChangeManagedPostgresRollbackSwitchTakeoverAck, error) {
	claimed, scope, err := executionplan.OpenManagedPostgresRollbackSwitchTakeoverRequest(
		request,
		authorization.Identity(),
	)
	if err != nil {
		return nil, err
	}
	_, started, startProof, err := executionplan.OpenManagedPostgresRollbackSwitchRequest(
		request.GetScope().GetOriginal(),
		claimed.Executor,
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
	prepared, err := owner.changes.PrepareManagedPostgresRollbackSwitchTakeoverDispatch(
		ctx,
		view,
		scope,
		started,
		startProof,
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
	next, err := owner.PrepareInterruptedManagedPostgresRollbackSwitchDelivery(ctx, view, authorization)
	if err != nil {
		return nil, err
	}
	defer executionplan.ClearManagedPostgresRollbackSwitchRecoveryDelivery(next)
	return executionplan.EncodeManagedPostgresRollbackSwitchTakeoverAck(
		request,
		revision,
		prepared.ReplayRevision == 0,
		next,
	)
}
