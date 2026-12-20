package backingservices

import (
	"context"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/agentregistration"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

func (owner *InstanceRestoreWork) PrepareInterruptedManagedPostgresRollbackServingDelivery(ctx context.Context,
	view workqueue.ResumeView, authorization agentregistration.WorkAuthorization,
) (*agentpb.BackingChangeManagedPostgresRollbackServingRecoveryDelivery, error) {
	if view.CurrentExecutor || view.Checkpoint.Record == nil || view.Checkpoint.Record.Sequence != 4 {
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
		view.Checkpoint.Record.Sequence != 4 {
		return nil, err
	}
	guards, err := authorization.Conditions()
	if err != nil {
		return nil, err
	}
	prepared, err := owner.changes.PrepareManagedPostgresRollbackServingRecovery(
		ctx,
		view,
		authorization.Identity(),
		time.Now().UTC(),
	)
	if err != nil || prepared.Attempt.ID == "" {
		return nil, err
	}
	defer clear(prepared.Admission.OriginalArtifact)
	revision, err := owner.commitInstanceCheckpoint(
		ctx,
		prepared.Change,
		guards,
		prepared.Admission.DispatchRevision,
		prepared.ReplayRevision,
	)
	if err != nil {
		return nil, err
	}
	prepared.Recovery.Revision = revision
	return executionplan.EncodeManagedPostgresRollbackServingRecoveryDelivery(
		prepared.Attempt,
		prepared.Assignment,
		prepared.Admission,
		prepared.Recovery,
	)
}

func (owner *InstanceRestoreWork) ReportManagedPostgresRollbackServingRecovery(
	ctx context.Context,
	authorization agentregistration.WorkAuthorization,
	report *agentpb.BackingChangeManagedPostgresRollbackServingRecoveryReport,
) (*agentpb.BackingChangeManagedPostgresRollbackServingRecoveryAck, error) {
	claimed, observed, err := executionplan.OpenManagedPostgresRollbackServingRecoveryReport(
		report,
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
	if view.Attempt.Attempt.FinishedAt != nil {
		receipt, err := owner.changes.ReadManagedPostgresRollbackServingRecoveryTerminal(ctx, view, observed)
		if err != nil {
			return nil, err
		}
		return executionplan.EncodeManagedPostgresRollbackServingRecoveryAck(report, receipt.Revision, receipt.Proof)
	}
	guards, err := authorization.Conditions()
	if err != nil {
		return nil, err
	}
	prepared, err := owner.changes.PrepareManagedPostgresRollbackServedByReplacement(
		ctx,
		view,
		authorization.Identity(),
		observed,
		time.Now().UTC(),
	)
	if err != nil {
		return nil, err
	}
	revision, err := owner.commitInstanceCheckpoint(
		ctx,
		prepared.Change,
		guards,
		observed.Recovery.Revision,
		prepared.ReplayRevision,
	)
	if err != nil {
		return nil, err
	}
	view, err = owner.readManagedPostgresRollbackRecoveryResult(ctx, retained, claimed)
	if err != nil {
		return nil, err
	}
	if view.Attempt.Attempt.FinishedAt == nil {
		if err := owner.settleManagedPostgresRollbackServing(ctx, retained, view, prepared.Proof); err != nil {
			return nil, err
		}
	}
	return executionplan.EncodeManagedPostgresRollbackServingRecoveryAck(report, revision, prepared.Proof)
}

func (owner *InstanceRestoreWork) readManagedPostgresRollbackRecoveryResult(ctx context.Context,
	retained agentregistration.WorkAuthorization, claimed workexecution.Attempt,
) (workqueue.ResumeView, error) {
	view, err := retained.ReadResult(ctx, owner.queue, claimed.TaskID, claimed.WorkItemID, claimed.ID)
	if err != nil {
		return workqueue.ResumeView{}, err
	}
	saved := view.Attempt.Attempt
	if view.Work.Task.Task.Action != workexecution.ActionRollback ||
		view.Work.Item.Item.Operation != workexecution.BackingChange ||
		!workexecution.SameAssignment(saved, claimed) ||
		saved.StartedAt == nil ||
		claimed.StartedAt == nil ||
		!saved.StartedAt.Equal(*claimed.StartedAt) {
		return workqueue.ResumeView{}, invalidBackingChangeCompletion()
	}
	return view, nil
}
