package backingservices

import (
	"context"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/agentregistration"
	"github.com/AlanD20/groundplane/internal/infra/etcd/backingchange"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

func (owner *InstanceRestoreWork) PrepareInterruptedDirectPostgresDelivery(
	ctx context.Context,
	view workqueue.ResumeView,
	authorization agentregistration.WorkAuthorization,
) (*agentpb.BackingChangeDirectPostgresInterruptedDelivery, error) {
	if view.Work.Task.Task.Action != workexecution.ActionRestore || view.Checkpoint.Record == nil ||
		view.Checkpoint.Record.Sequence != 8 && view.Checkpoint.Record.Sequence != 9 {
		return nil, nil
	}
	ref, revision := backingChangeAttemptRef(view.Attempt.Attempt), view.Work.ReadRevision
	snapshot, err := owner.changes.Read(ctx, ref, revision)
	if err != nil || snapshot.Plan.Mode != change.Direct || snapshot.Plan.Operation != change.ReplaceWithDatabase {
		return nil, err
	}
	session, err := authorization.Conditions()
	if err != nil {
		return nil, err
	}
	replacement := authorization.Identity()
	if view.Checkpoint.Record.Sequence == 8 {
		grant, err := owner.changes.PrepareInterruptedDirectPostgresEndpointGrant(
			ctx,
			ref,
			revision,
			replacement,
			time.Now().UTC(),
		)
		if err != nil {
			return nil, err
		}
		revision, err = owner.commitInstanceCheckpoint(
			ctx,
			grant.Change,
			session,
			view.Checkpoint.Revision,
			grant.ReplayRevision,
		)
		if err != nil {
			return nil, err
		}
	}
	scope, err := owner.changes.ReadInterruptedDirectPostgresEndpoint(ctx, ref, revision, replacement)
	if err != nil {
		return nil, err
	}
	inputs := scope.Inputs
	defer clear(inputs.Artifact)
	defer clear(inputs.Runtime)
	defer clear(inputs.PriorRuntime)
	defer clear(inputs.PriorAbsence)
	guards, err := keyvalue.MergeExactGuards(scope.Conditions, session)
	if err != nil {
		return nil, err
	}
	if err := owner.changes.ConfirmGrantReplay(ctx, guards); err != nil {
		return nil, err
	}
	plan, reference, err := executionplan.CaptureBackingChangePlan(scope.Plan)
	if err != nil || reference != scope.Forward.Input {
		return nil, invalidBackingChangeCompletion()
	}
	progress, err := executionplan.CaptureBackingChangeProgress(scope.Plan, scope.Cutover, scope.GrantRevision)
	if err != nil {
		return nil, err
	}
	forward, err := workexecution.EncodeAgentAttempt(scope.Forward)
	if err != nil {
		return nil, err
	}
	assignment := &agentpb.BackingChangeAssignment{Attempt: forward, Plan: plan, CutoverProgress: progress,
		RestoreArtifact: inputs.Artifact, RuntimeInput: inputs.Runtime, PriorRuntimeInput: inputs.PriorRuntime,
		PendingGrantRevision: scope.GrantRevision, VerifiedPostgresCandidate: executionplan.EncodeDormantBackingCandidate(scope.Start.Started.Prepared),
		StartedPostgresCandidate:        executionplan.EncodeStartedBackingPostgresCandidate(scope.Start.Started),
		StartedPostgresDispatchRevision: scope.Start.DispatchRevision}
	return executionplan.EncodeInterruptedDirectPostgresDelivery(executionplan.InterruptedDirectPostgresScope{
		Forward: scope.Forward, Replacement: replacement, EnableGrant: scope.Start.GrantRevision,
		StartDispatch: scope.Start.DispatchRevision, EndpointGrant: scope.GrantRevision, AdmittedAt: scope.AdmittedAt, Original: scope.Original,
	}, assignment)
}

func (owner *InstanceRestoreWork) ReportInterruptedDirectPostgres(
	ctx context.Context,
	authorization agentregistration.WorkAuthorization,
	wire *agentpb.BackingChangeDirectPostgresInterruptedReport,
) (*agentpb.BackingChangeDirectPostgresInterruptedAck, error) {
	scope, started, observedAt, err := executionplan.OpenInterruptedDirectPostgresReport(wire, authorization.Identity())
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
	attempt := view.Attempt.Attempt
	if view.CurrentExecutor || view.Work.Task.Task.Action != workexecution.ActionRestore ||
		view.Work.Item.Item.Operation != workexecution.BackingChange ||
		!workexecution.SameAssignment(scope.Forward, attempt) ||
		attempt.StartedAt == nil ||
		!attempt.StartedAt.Equal(*scope.Forward.StartedAt) {
		return nil, invalidBackingChangeCompletion()
	}
	session, err := authorization.Conditions()
	if err != nil {
		return nil, err
	}
	report := backingchange.InterruptedDirectPostgresStartReport{Forward: scope.Forward, Replacement: scope.Replacement,
		AdmittedAt: scope.AdmittedAt, Original: scope.Original, Enabled: backingchange.PostgresCandidateEnabledRequest{
			GrantRevision: scope.EnableGrant, DispatchRevision: scope.StartDispatch, ObservedAt: observedAt, Started: started}}
	ref, revision := backingChangeAttemptRef(attempt), view.Work.ReadRevision
	var prepared backingchange.PreparedReceipt
	var receipt change.Receipt
	minimumRevision := scope.StartDispatch
	if scope.EndpointGrant == 0 {
		result, err := owner.changes.PrepareInterruptedDirectPostgresStartedReceipt(
			ctx,
			ref,
			revision,
			report,
			time.Now().UTC(),
		)
		if err != nil {
			return nil, err
		}
		prepared, receipt = result.PreparedReceipt, result.Receipt
	} else {
		result, err := owner.changes.PrepareInterruptedDirectPostgresEndpointReceipt(ctx, ref, revision, report, scope.EndpointGrant, time.Now().UTC())
		if err != nil {
			return nil, err
		}
		minimumRevision = scope.EndpointGrant
		prepared, receipt = result.PreparedReceipt, result.Receipt
	}
	recorded, err := owner.commitInstanceCheckpoint(
		ctx,
		prepared.Change,
		session,
		minimumRevision,
		prepared.ReplayRevision,
	)
	if err != nil {
		return nil, err
	}
	raw, err := executionplan.EncodeInterruptedDirectPostgresReceipt(receipt)
	if err != nil {
		return nil, err
	}
	ack := &agentpb.BackingChangeDirectPostgresInterruptedAck{
		Accepted:        proto.CloneOf(wire),
		Receipt:         raw,
		ReceiptRevision: recorded,
	}
	view, err = retained.ReadResult(ctx, owner.queue, scope.Forward.TaskID, scope.Forward.WorkItemID, scope.Forward.ID)
	if err != nil {
		return nil, err
	}
	if scope.EndpointGrant == 0 {
		ack.EndpointDelivery, err = owner.PrepareInterruptedDirectPostgresDelivery(ctx, view, authorization)
	} else {
		ack.ServingDelivery, err = owner.PrepareInterruptedServingDelivery(ctx, view, authorization, true, false)
	}
	if err != nil {
		return nil, err
	}
	if _, err := executionplan.OpenInterruptedDirectPostgresAck(ack, wire, scope.Replacement); err != nil {
		return nil, err
	}
	return ack, nil
}
