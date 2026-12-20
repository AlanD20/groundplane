package backingservices

import (
	"context"
	"encoding/hex"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/agentregistration"
	"github.com/AlanD20/groundplane/internal/infra/etcd/backingchange"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

func (owner *InstanceRestoreWork) ManagedPostgresRestartRequest(
	ctx context.Context,
	authorization agentregistration.WorkAuthorization,
	request *agentpb.BackingChangeManagedPostgresRestartRequest,
) (*agentpb.BackingChangeManagedPostgresRestartDelivery, error) {
	forward, err := executionplan.OpenManagedPostgresRestartRequest(request, authorization.Identity())
	if err != nil {
		return nil, err
	}
	view, _, err := owner.readManagedPostgresRestartAttempt(ctx, authorization, forward)
	if err != nil {
		return nil, err
	}
	return owner.managedPostgresRestartDelivery(ctx, view, authorization)
}

func (owner *InstanceRestoreWork) PrepareInterruptedManagedPostgresRestartDelivery(
	ctx context.Context,
	view workqueue.ResumeView,
	authorization agentregistration.WorkAuthorization,
) (*agentpb.BackingChangeManagedPostgresRestartDelivery, error) {
	if view.Work.Task.Task.Action != workexecution.ActionRestore || view.CurrentExecutor ||
		view.Checkpoint.Record == nil || view.Checkpoint.Record.Sequence != 12 {
		return nil, nil
	}
	ref, revision := backingChangeAttemptRef(view.Attempt.Attempt), view.Work.ReadRevision
	snapshot, err := owner.changes.Read(ctx, ref, revision)
	if err != nil || snapshot.Plan.Mode != change.Managed {
		return nil, err
	}
	state, err := owner.changes.ReadManagedPostgresRestartPolicy(ctx, ref, revision)
	if err != nil || state.Receipt != nil {
		return nil, err
	}
	return owner.managedPostgresRestartDelivery(ctx, view, authorization)
}

func (owner *InstanceRestoreWork) managedPostgresRestartDelivery(ctx context.Context, view workqueue.ResumeView,
	authorization agentregistration.WorkAuthorization,
) (*agentpb.BackingChangeManagedPostgresRestartDelivery, error) {
	scope, assignment, err := owner.managedPostgresRestartPayload(ctx, view, authorization)
	if err != nil {
		return nil, err
	}
	defer clear(assignment.RestoreArtifact)
	defer clear(assignment.RuntimeInput)
	defer clear(assignment.PriorRuntimeInput)
	defer clear(assignment.PriorAbsenceInput)
	defer clear(assignment.PriorAbsenceInput)
	return executionplan.EncodeManagedPostgresRestartDelivery(executionplan.ManagedPostgresRestartScope{
		Forward: scope.Forward, Actor: authorization.Identity(), Switch: scope.Switch, SwitchRevision: scope.SwitchRevision,
		Basis:           executionplan.ManagedPostgresRestartBasis(scope.Basis),
		ReceiptRevision: scope.ReceiptRevision, ReceiptProof: scope.ReceiptProof,
	}, assignment)
}

func (owner *InstanceRestoreWork) ManagedPostgresRestartAction(
	ctx context.Context,
	authorization agentregistration.WorkAuthorization,
	request *agentpb.BackingChangeManagedPostgresRestartActionRequest,
) (*agentpb.BackingChangeManagedPostgresRestartGrant, error) {
	scope, before, err := executionplan.OpenManagedPostgresRestartActionRequest(request, authorization.Identity())
	if err != nil {
		return nil, err
	}
	view, _, err := owner.readManagedPostgresRestartAttempt(ctx, authorization, scope.Forward)
	if err != nil {
		return nil, err
	}
	guards, err := authorization.Conditions()
	if err != nil {
		return nil, err
	}
	prepared, err := owner.changes.PrepareManagedPostgresRestartAction(
		ctx,
		backingChangeAttemptRef(view.Attempt.Attempt),
		view.Work.ReadRevision,
		authorization.Identity(),
		backingchange.ManagedPostgresRestartBasis(scope.Basis),
		scope.Switch,
		scope.SwitchRevision,
		(*backingchange.ManagedPostgresRestartObservation)(before),
		time.Now().UTC(),
	)
	if err != nil {
		return nil, err
	}
	revision, err := owner.commitInstanceCheckpoint(
		ctx,
		prepared.Change,
		guards,
		scope.Basis.ServingRevision,
		prepared.ReplayRevision,
	)
	if err != nil {
		return nil, err
	}
	return executionplan.EncodeManagedPostgresRestartGrant(request, executionplan.ManagedPostgresRestartGrant{
		Revision: revision, AdmittedAt: prepared.AdmittedAt, ExpiresAt: prepared.ExpiresAt,
		Replay: prepared.ReplayRevision != 0, Absent: prepared.Absent,
	})
}

func (owner *InstanceRestoreWork) ManagedPostgresRestartReport(
	ctx context.Context,
	authorization agentregistration.WorkAuthorization,
	wire *agentpb.BackingChangeManagedPostgresRestartReport,
) (*agentpb.BackingChangeManagedPostgresRestartAck, error) {
	scope, report, err := executionplan.OpenManagedPostgresRestartReport(wire, authorization.Identity())
	if err != nil {
		return nil, err
	}
	view, retained, err := owner.readManagedPostgresRestartAttempt(ctx, authorization, scope.Forward)
	if err != nil {
		return nil, err
	}
	ref, revision := backingChangeAttemptRef(view.Attempt.Attempt), view.Work.ReadRevision
	guards, err := authorization.Conditions()
	if err != nil {
		return nil, err
	}
	native := backingchange.ManagedPostgresRestartReport{Basis: backingchange.ManagedPostgresRestartBasis(report.Basis),
		ActionRevision: report.ActionRevision, Observed: backingchange.ManagedPostgresRestartObservation(report.Observed)}
	prepared, err := owner.changes.PrepareManagedPostgresRestartReport(ctx, ref, revision, authorization.Identity(),
		scope.Switch, scope.SwitchRevision, native, time.Now().UTC())
	if err != nil {
		return nil, err
	}
	receiptRevision, err := owner.commitInstanceCheckpoint(
		ctx,
		prepared.Change,
		guards,
		report.ActionRevision,
		prepared.ReplayRevision,
	)
	if err != nil {
		return nil, err
	}
	if !view.CurrentExecutor {
		view, err = retained.ReadResult(ctx, owner.queue, ref.TaskID, ref.WorkID, ref.AttemptID)
		if err != nil {
			return nil, err
		}
		if view.Attempt.Attempt.FinishedAt == nil {
			if err := owner.settleInstanceRestoreServing(ctx, retained, view, scope.Basis.ServingProof); err != nil {
				return nil, err
			}
		}
	}
	return executionplan.EncodeManagedPostgresRestartAck(wire, receiptRevision)
}

func (owner *InstanceRestoreWork) managedPostgresRestartPayload(ctx context.Context, view workqueue.ResumeView,
	authorization agentregistration.WorkAuthorization,
) (backingchange.ManagedPostgresRestartDelivery, *agentpb.BackingChangeAssignment, error) {
	var zero backingchange.ManagedPostgresRestartDelivery
	ref, revision := backingChangeAttemptRef(view.Attempt.Attempt), view.Work.ReadRevision
	scope, err := owner.changes.ReadManagedPostgresRestartDelivery(ctx, ref, revision, authorization.Identity())
	if err != nil {
		return zero, nil, err
	}
	input := scope.Inputs
	keep := false
	defer func() {
		if !keep {
			clear(input.Artifact)
			clear(input.Runtime)
			clear(input.PriorRuntime)
			clear(input.PriorAbsence)
		}
	}()
	session, err := authorization.Conditions()
	if err != nil {
		return zero, nil, err
	}
	guards, err := keyvalue.MergeExactGuards(scope.Conditions, session)
	if err != nil {
		return zero, nil, err
	}
	if err := owner.changes.ConfirmGrantReplay(ctx, guards); err != nil {
		return zero, nil, err
	}
	plan, reference, err := executionplan.CaptureBackingChangePlan(scope.Plan)
	if err != nil || reference != scope.Forward.Input {
		return zero, nil, invalidBackingChangeCompletion()
	}
	progress, err := executionplan.CaptureBackingChangeProgress(scope.Plan, scope.Cutover, 0)
	if err != nil {
		return zero, nil, err
	}
	endpoint, sealed, err := executionplan.CaptureManagedEndpointAuthority(scope.Plan, scope.Endpoint)
	if err != nil || sealed.GetInputId() != scope.Basis.EndpointInput.ID ||
		hex.EncodeToString(sealed.GetSha256()) != scope.Basis.EndpointInput.SHA256 {
		return zero, nil, invalidBackingChangeCompletion()
	}
	forward, err := workexecution.EncodeAgentAttempt(scope.Forward)
	if err != nil {
		return zero, nil, err
	}
	candidate := scope.Basis.Serving.Candidate
	assignment := &agentpb.BackingChangeAssignment{Attempt: forward, Plan: plan, CutoverProgress: progress,
		RestoreArtifact: input.Artifact, RuntimeInput: input.Runtime, PriorRuntimeInput: input.PriorRuntime, PriorAbsenceInput: input.PriorAbsence,
		ManagedEndpointAuthority: endpoint, ManagedEndpointInput: sealed,
		VerifiedPostgresCandidate:       executionplan.EncodeDormantBackingCandidate(candidate.Prepared),
		StartedPostgresCandidate:        executionplan.EncodeStartedBackingPostgresCandidate(candidate),
		StartedPostgresDispatchRevision: scope.StartDispatch}
	keep = true
	return scope, assignment, nil
}

func (owner *InstanceRestoreWork) readManagedPostgresRestartAttempt(
	ctx context.Context,
	authorization agentregistration.WorkAuthorization,
	forward workexecution.Attempt,
) (workqueue.ResumeView, agentregistration.WorkAuthorization, error) {
	retained, err := authorization.ForReceipt(forward.Executor)
	if err != nil {
		return workqueue.ResumeView{}, agentregistration.WorkAuthorization{}, err
	}
	view, err := retained.ReadResult(ctx, owner.queue, forward.TaskID, forward.WorkItemID, forward.ID)
	if err != nil {
		return workqueue.ResumeView{}, agentregistration.WorkAuthorization{}, err
	}
	attempt := view.Attempt.Attempt
	if !workexecution.SameAssignment(forward, attempt) || attempt.StartedAt == nil ||
		(forward.StartedAt != nil && !forward.StartedAt.Equal(*attempt.StartedAt)) ||
		view.Work.Task.Task.Action != workexecution.ActionRestore || view.Work.Item.Item.Operation != workexecution.BackingChange {
		return workqueue.ResumeView{}, agentregistration.WorkAuthorization{}, invalidBackingChangeCompletion()
	}
	return view, retained, nil
}
