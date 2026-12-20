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

func (owner *InstanceRestoreWork) PrepareInterruptedManagedPostgresRollbackStartedDelivery(ctx context.Context,
	view workqueue.ResumeView, authorization agentregistration.WorkAuthorization,
) (*agentpb.BackingChangeManagedPostgresRollbackStartedRecoveryDelivery, error) {
	if view.CurrentExecutor || view.Checkpoint.Record == nil || view.Checkpoint.Record.Sequence != 2 {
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
		view.Checkpoint.Record.Sequence != 2 {
		return nil, err
	}
	guards, err := authorization.Conditions()
	if err != nil {
		return nil, err
	}
	prepared, err := owner.changes.PrepareManagedPostgresRollbackStartedRecovery(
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
		prepared.Admission.Revision,
		prepared.ReplayRevision,
	)
	if err != nil {
		return nil, err
	}
	prepared.Recovery.Revision = revision
	return executionplan.EncodeManagedPostgresRollbackStartedRecoveryDelivery(
		prepared.Attempt,
		prepared.Assignment,
		prepared.Admission,
		prepared.Recovery,
	)
}

func (owner *InstanceRestoreWork) ReportManagedPostgresRollbackStartedRecovery(
	ctx context.Context,
	authorization agentregistration.WorkAuthorization,
	report *agentpb.BackingChangeManagedPostgresRollbackStartedRecoveryReport,
) (*agentpb.BackingChangeManagedPostgresRollbackStartedRecoveryAck, error) {
	claimed, observed, err := executionplan.OpenManagedPostgresRollbackStartedRecoveryReport(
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
	guards, err := authorization.Conditions()
	if err != nil {
		return nil, err
	}
	prepared, err := owner.changes.PrepareManagedPostgresRollbackStartedByReplacement(
		ctx,
		view,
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
	next, err := owner.PrepareInterruptedManagedPostgresRollbackSwitchTakeover(ctx, view, authorization)
	if err != nil {
		return nil, err
	}
	defer executionplan.ClearManagedPostgresRollbackSwitchTakeoverDelivery(next)
	return executionplan.EncodeManagedPostgresRollbackStartedRecoveryAck(report, revision, prepared.Proof, next)
}
