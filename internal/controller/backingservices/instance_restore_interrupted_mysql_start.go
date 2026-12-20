package backingservices

import (
	"context"
	"time"

	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/agentregistration"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

func (owner *InstanceRestoreWork) PrepareInterruptedMySQLStartDelivery(ctx context.Context, view workqueue.ResumeView,
	authorization agentregistration.WorkAuthorization,
) (*agentpb.BackingChangeMySQLStartReadbackDelivery, error) {
	if view.Work.Task.Task.Action != workexecution.ActionRestore || view.Checkpoint.Record == nil ||
		view.Checkpoint.Record.Sequence != 7 {
		return nil, nil
	}
	ref := backingChangeAttemptRef(view.Attempt.Attempt)
	revision := view.Work.ReadRevision
	replacement := authorization.Identity()
	guards, err := authorization.Conditions()
	if err != nil {
		return nil, err
	}
	prepared, err := owner.changes.PrepareInterruptedMySQLStartReadback(
		ctx,
		ref,
		revision,
		replacement,
		time.Now().UTC(),
	)
	if err != nil || prepared.Inspection.DispatchRevision == 0 {
		return nil, err
	}
	defer prepared.Inspection.Clear()
	lease, err := owner.commitInstanceCheckpoint(
		ctx,
		prepared.Change,
		guards,
		prepared.Inspection.DispatchRevision,
		prepared.ReplayRevision,
	)
	if err != nil {
		return nil, err
	}
	committed, err := owner.changes.ReadInterruptedMySQLStartReadback(
		ctx,
		ref,
		max(revision, lease),
		replacement,
		lease,
		time.Now().UTC(),
	)
	if err != nil {
		return nil, err
	}
	defer committed.Inspection.Clear()
	confirmed, err := keyvalue.MergeExactGuards(committed.Change.Conditions, guards)
	if err != nil {
		return nil, err
	}
	if err := owner.changes.ConfirmGrantReplay(ctx, confirmed); err != nil {
		return nil, err
	}
	inspection := committed.Inspection
	plan, planRef, err := executionplan.CaptureBackingChangePlan(inspection.Plan)
	if err != nil || planRef != inspection.Forward.Input {
		return nil, invalidBackingChangeCompletion()
	}
	progress, err := executionplan.CaptureBackingChangeProgress(
		inspection.Plan,
		inspection.Cutover,
		inspection.GrantRevision,
	)
	if err != nil {
		return nil, err
	}
	identity, err := workexecution.EncodeAgentAttempt(inspection.Forward)
	if err != nil {
		return nil, err
	}
	intent, err := executionplan.DecodeMySQLCandidateStartRequest(inspection.StartIntent)
	if err != nil {
		return nil, err
	}
	return executionplan.EncodeMySQLStartReadbackDelivery(executionplan.MySQLStartReadbackScope{
		Forward: inspection.Forward, Replacement: replacement, Intent: intent, DispatchRevision: inspection.DispatchRevision,
		DispatchAdmittedAt: inspection.AdmittedAt, LeaseRevision: lease, AdmittedAt: committed.AdmittedAt, ExpiresAt: committed.ExpiresAt,
	}, &agentpb.BackingChangeAssignment{
		Attempt: identity, Plan: plan, CutoverProgress: progress, PendingGrantRevision: inspection.GrantRevision,
		RestoreArtifact: inspection.Inputs.Artifact, RuntimeInput: inspection.Inputs.Runtime, PriorRuntimeInput: inspection.Inputs.PriorRuntime,
		PriorAbsenceInput: inspection.Inputs.PriorAbsence, VerifiedMysqlFinalData: inspection.FinalData,
	})
}

func (owner *InstanceRestoreWork) ReportInterruptedMySQLStart(
	ctx context.Context,
	authorization agentregistration.WorkAuthorization,
	report *agentpb.BackingChangeMySQLStartReadbackReport,
) (*agentpb.BackingChangeMySQLStartReadbackAck, error) {
	replacement := authorization.Identity()
	scope, _, err := executionplan.OpenMySQLStartReadbackReport(report, replacement)
	if err != nil {
		return nil, err
	}
	retained, err := authorization.ForReceipt(scope.Forward.Executor)
	if err != nil {
		return nil, err
	}
	view, err := retained.ReadResult(ctx, owner.queue, scope.Forward.TaskID, scope.Forward.WorkItemID, scope.Forward.ID)
	if err != nil {
		return nil, err
	}
	if view.Work.Task.Task.Action != workexecution.ActionRestore ||
		view.Work.Item.Item.Operation != workexecution.BackingChange {
		return nil, invalidBackingChangeCompletion()
	}
	guards, err := authorization.Conditions()
	if err != nil {
		return nil, err
	}
	pending, err := owner.changes.PrepareInterruptedMySQLStartedReceipt(
		ctx,
		backingChangeAttemptRef(view.Attempt.Attempt),
		view.Work.ReadRevision,
		report,
		replacement,
		time.Now().UTC(),
	)
	if err != nil {
		return nil, err
	}
	revision, err := owner.commitInstanceCheckpoint(
		ctx,
		pending.Change,
		guards,
		scope.LeaseRevision,
		pending.ReplayRevision,
	)
	if err != nil {
		return nil, err
	}
	started, err := executionplan.EncodeRecoveredMySQLCandidateStarted(report)
	if err != nil {
		return nil, err
	}
	receipt, err := executionplan.EncodeMySQLCandidateStartedAck(started, pending.Receipt, revision)
	if err != nil {
		return nil, err
	}
	return &agentpb.BackingChangeMySQLStartReadbackAck{Accepted: proto.CloneOf(report), Receipt: receipt}, nil
}
