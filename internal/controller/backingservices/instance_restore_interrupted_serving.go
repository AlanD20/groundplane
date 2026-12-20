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

func (owner *InstanceRestoreWork) PrepareInterruptedServingDelivery(ctx context.Context, view workqueue.ResumeView,
	authorization agentregistration.WorkAuthorization, allowProbe, managedReady bool,
) (*agentpb.BackingChangePostgresInterruptedServingDelivery, error) {
	if view.Work.Task.Task.Action != workexecution.ActionRestore || view.Checkpoint.Record == nil ||
		view.Checkpoint.Record.Sequence != 10 && view.Checkpoint.Record.Sequence != 11 {
		return nil, nil
	}
	ref := backingChangeAttemptRef(view.Attempt.Attempt)
	revision := view.Work.ReadRevision
	snapshot, err := owner.changes.Read(ctx, ref, revision)
	if err != nil || snapshot.Plan.Mode == change.Managed && !managedReady {
		return nil, err
	}
	session, err := authorization.Conditions()
	if err != nil {
		return nil, err
	}
	replacement := authorization.Identity()
	if view.Checkpoint.Record.Sequence == 10 {
		grant, err := owner.changes.PrepareInterruptedPostgresServingGrant(
			ctx,
			ref,
			revision,
			replacement,
			time.Now().UTC(),
			allowProbe,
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
	scope, err := owner.changes.ReadInterruptedPostgresServingInspection(ctx, ref, revision, replacement)
	var probe executionplan.InterruptedPostgresServingProbeAuthorization
	if err != nil && allowProbe {
		scope, probe, err = owner.prepareInterruptedServingProbe(ctx, ref, revision, replacement, session)
	}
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
	identity, err := workexecution.EncodeAgentAttempt(scope.Forward)
	if err != nil {
		return nil, err
	}
	assignment := &agentpb.BackingChangeAssignment{Attempt: identity, Plan: plan, CutoverProgress: progress,
		RestoreArtifact: inputs.Artifact, RuntimeInput: inputs.Runtime, PriorRuntimeInput: inputs.PriorRuntime,
		PriorAbsenceInput: inputs.PriorAbsence, PendingGrantRevision: scope.GrantRevision,
		VerifiedPostgresCandidate:       executionplan.EncodeDormantBackingCandidate(scope.Candidate.Prepared),
		StartedPostgresCandidate:        executionplan.EncodeStartedBackingPostgresCandidate(scope.Candidate),
		StartedPostgresDispatchRevision: scope.DispatchRevision}
	if scope.ManagedEndpoint != nil {
		endpoint, sealed, err := executionplan.CaptureManagedEndpointAuthority(scope.Plan, *scope.ManagedEndpoint)
		if err != nil || sealed.GetInputId() != scope.EndpointInput.ID ||
			hex.EncodeToString(sealed.GetSha256()) != scope.EndpointInput.SHA256 {
			return nil, invalidBackingChangeCompletion()
		}
		assignment.ManagedEndpointAuthority = endpoint
		assignment.ManagedEndpointInput = sealed
	}
	return executionplan.EncodeInterruptedPostgresServingDelivery(executionplan.InterruptedPostgresServingScope{
		Forward: scope.Forward, Replacement: scope.Replacement, GrantRevision: scope.GrantRevision,
		DispatchRevision: scope.DispatchRevision, Candidate: scope.Candidate, ProbeAuthorization: probe,
	}, assignment)
}

func (owner *InstanceRestoreWork) prepareInterruptedServingProbe(
	ctx context.Context,
	ref backingchange.AttemptRef,
	revision int64,
	replacement workexecution.Identity,
	session []keyvalue.Condition,
) (backingchange.InterruptedPostgresServingInspection, executionplan.InterruptedPostgresServingProbeAuthorization, error) {
	var noScope backingchange.InterruptedPostgresServingInspection
	var noProbe executionplan.InterruptedPostgresServingProbeAuthorization
	prepared, err := owner.changes.PrepareInterruptedPostgresServingProbe(
		ctx,
		ref,
		revision,
		replacement,
		time.Now().UTC(),
	)
	if err != nil {
		return noScope, noProbe, err
	}
	authorizationRevision, err := owner.commitInstanceCheckpoint(
		ctx,
		prepared.Change,
		session,
		revision,
		prepared.ReplayRevision,
	)
	if err != nil {
		return noScope, noProbe, err
	}
	scope, expires, err := owner.changes.ReadInterruptedPostgresServingProbe(
		ctx,
		ref,
		max(revision, authorizationRevision),
		replacement,
		authorizationRevision,
		time.Now().UTC(),
	)
	if err != nil {
		return noScope, noProbe, err
	}
	return scope, executionplan.InterruptedPostgresServingProbeAuthorization{
		AuthorizationRevision: authorizationRevision, ExpiresAt: expires,
	}, nil
}

func (owner *InstanceRestoreWork) ReportInterruptedServing(
	ctx context.Context,
	authorization agentregistration.WorkAuthorization,
	report *agentpb.BackingChangePostgresInterruptedServingReport,
) (*agentpb.BackingChangePostgresInterruptedServingAck, error) {
	scope, observation, err := executionplan.OpenInterruptedPostgresServingReport(report, authorization.Identity())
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
	if view.Work.Task.Task.Action != workexecution.ActionRestore ||
		view.Work.Item.Item.Operation != workexecution.BackingChange ||
		view.CurrentExecutor ||
		!workexecution.SameAssignment(scope.Forward, attempt) ||
		attempt.StartedAt == nil ||
		!attempt.StartedAt.Equal(*scope.Forward.StartedAt) {
		return nil, invalidBackingChangeCompletion()
	}
	session, err := authorization.Conditions()
	if err != nil {
		return nil, err
	}
	receipt, revision, err := owner.changes.PublishInterruptedPostgresServingReceipt(
		ctx,
		backingChangeAttemptRef(attempt),
		view.Work.ReadRevision,
		authorization.Identity(),
		scope.DispatchRevision,
		backingchange.PostgresServingRequest{
			GrantRevision: scope.GrantRevision,
			Observation:   observation,
		},
		session,
		time.Now().UTC(),
	)
	if err != nil {
		return nil, err
	}
	view, err = retained.ReadResult(ctx, owner.queue, scope.Forward.TaskID, scope.Forward.WorkItemID, scope.Forward.ID)
	if err != nil {
		return nil, err
	}
	if view.Attempt.Attempt.FinishedAt == nil {
		policy, err := owner.PrepareInterruptedManagedPostgresRestartDelivery(ctx, view, authorization)
		if err != nil {
			return nil, err
		}
		if policy != nil {
			ack, err := executionplan.EncodeInterruptedPostgresServingAck(report, receipt.Proof, revision)
			if err != nil {
				executionplan.ClearManagedPostgresRestartDelivery(policy)
				return nil, err
			}
			ack.ManagedRestartDelivery = policy
			return ack, nil
		}
		if err := owner.settleInstanceRestoreServing(ctx, retained, view, receipt.Proof); err != nil {
			return nil, err
		}
	} else if view.Attempt.Attempt.Outcome != workexecution.Succeeded || view.Attempt.Attempt.Result == nil ||
		*view.Attempt.Attempt.Result != receipt.Proof {
		return nil, invalidBackingChangeCompletion()
	}
	return executionplan.EncodeInterruptedPostgresServingAck(report, receipt.Proof, revision)
}
