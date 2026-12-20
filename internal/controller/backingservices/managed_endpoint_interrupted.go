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

func (owner *InstanceRestoreWork) PrepareInterruptedManagedEndpointDelivery(
	ctx context.Context,
	view workqueue.ResumeView,
	authorization agentregistration.WorkAuthorization,
) (*agentpb.BackingChangeManagedEndpointInterruptedDelivery, error) {
	if view.Work.Task.Task.Action != workexecution.ActionRestore || view.Checkpoint.Record == nil ||
		(view.Checkpoint.Record.Sequence != 8 && view.Checkpoint.Record.Sequence != 9) {
		return nil, nil
	}
	ref, revision := backingChangeAttemptRef(view.Attempt.Attempt), view.Work.ReadRevision
	snapshot, err := owner.changes.Read(ctx, ref, revision)
	if err != nil || snapshot.Plan.Mode != change.Managed {
		return nil, err
	}
	replacement := authorization.Identity()
	session, err := authorization.Conditions()
	if err != nil {
		return nil, err
	}
	if view.Checkpoint.Record.Sequence == 8 {
		prepared, err := owner.changes.PrepareInterruptedManagedEndpointGrant(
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
			prepared.Change,
			session,
			view.Checkpoint.Revision,
			prepared.ReplayRevision,
		)
		if err != nil {
			return nil, err
		}
	}
	prepared, err := owner.changes.PrepareInterruptedManagedEndpointContinuation(
		ctx,
		ref,
		revision,
		replacement,
		time.Now().UTC(),
	)
	if err != nil {
		return nil, err
	}
	continuationRevision, err := owner.commitInstanceCheckpoint(
		ctx,
		prepared.Change,
		session,
		prepared.GrantRevision,
		prepared.ReplayRevision,
	)
	if err != nil {
		return nil, err
	}
	scope, continuation, err := owner.changes.ReadInterruptedManagedEndpointContinuation(
		ctx,
		ref,
		max(revision, continuationRevision),
		replacement,
		continuationRevision,
		time.Now().UTC(),
	)
	if err != nil {
		return nil, err
	}
	input := scope.Inputs
	defer clear(input.Artifact)
	defer clear(input.Runtime)
	defer clear(input.PriorRuntime)
	defer clear(input.PriorAbsence)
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
	endpoint, sealed, err := executionplan.CaptureManagedEndpointAuthority(scope.Plan, scope.Authority)
	if err != nil || sealed.GetInputId() != scope.AuthorityInput.ID ||
		hex.EncodeToString(sealed.GetSha256()) != scope.AuthorityInput.SHA256 {
		return nil, invalidBackingChangeCompletion()
	}
	attempt, err := workexecution.EncodeAgentAttempt(scope.Forward)
	if err != nil {
		return nil, err
	}
	assignment := &agentpb.BackingChangeAssignment{Attempt: attempt, Plan: plan, CutoverProgress: progress,
		RestoreArtifact: input.Artifact, RuntimeInput: input.Runtime, PriorRuntimeInput: input.PriorRuntime, PriorAbsenceInput: input.PriorAbsence,
		PendingGrantRevision: scope.GrantRevision, ManagedEndpointAuthority: endpoint, ManagedEndpointInput: sealed,
		VerifiedPostgresCandidate:       executionplan.EncodeDormantBackingCandidate(scope.Candidate.Prepared),
		StartedPostgresCandidate:        executionplan.EncodeStartedBackingPostgresCandidate(scope.Candidate),
		StartedPostgresDispatchRevision: scope.StartDispatch}
	return executionplan.EncodeInterruptedManagedEndpointDelivery(executionplan.InterruptedManagedEndpointScope{
		Forward: scope.Forward, Replacement: replacement, GrantRevision: scope.GrantRevision,
		DispatchRevision: scope.DispatchRevision, AdmittedAt: scope.AdmittedAt, Candidate: scope.Candidate,
		ContinuationRevision: continuation.Revision, ContinuationExpiresAt: continuation.ExpiresAt,
	}, assignment)
}

func (owner *InstanceRestoreWork) ReportInterruptedManagedEndpoint(
	ctx context.Context,
	authorization agentregistration.WorkAuthorization,
	wire *agentpb.BackingChangeManagedEndpointInterruptedReport,
) (*agentpb.BackingChangeManagedEndpointInterruptedAck, error) {
	scope, report, err := executionplan.OpenInterruptedManagedEndpointReport(wire, authorization.Identity())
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
	prepared, err := owner.changes.PrepareInterruptedManagedEndpointReceipt(
		ctx,
		backingChangeAttemptRef(attempt),
		view.Work.ReadRevision,
		authorization.Identity(),
		scope.Candidate,
		scope.AdmittedAt,
		backingchange.InterruptedManagedEndpointContinuation{
			Revision:  scope.ContinuationRevision,
			ExpiresAt: scope.ContinuationExpiresAt,
		},
		report,
		time.Now().UTC(),
	)
	if err != nil {
		return nil, err
	}
	revision, err := owner.commitInstanceCheckpoint(
		ctx,
		prepared.Change,
		session,
		scope.DispatchRevision,
		prepared.ReplayRevision,
	)
	if err != nil {
		return nil, err
	}
	ack, err := executionplan.EncodeInterruptedManagedEndpointAck(wire, prepared.Receipt, revision)
	if err != nil {
		return nil, err
	}
	view, err = retained.ReadResult(ctx, owner.queue, scope.Forward.TaskID, scope.Forward.WorkItemID, scope.Forward.ID)
	if err != nil {
		return nil, err
	}
	ack.ServingDelivery, err = owner.PrepareInterruptedServingDelivery(ctx, view, authorization, true, true)
	if err != nil {
		return nil, err
	}
	return ack, nil
}
