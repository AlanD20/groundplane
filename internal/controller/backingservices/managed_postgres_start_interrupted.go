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

func (owner *InstanceRestoreWork) PrepareInterruptedManagedPostgresStartDelivery(
	ctx context.Context,
	view workqueue.ResumeView,
	authorization agentregistration.WorkAuthorization,
) (*agentpb.BackingChangeManagedPostgresStartInterruptedDelivery, error) {
	if view.Work.Task.Task.Action != workexecution.ActionRestore || view.Checkpoint.Record == nil ||
		view.Checkpoint.Record.Sequence != 7 {
		return nil, nil
	}
	ref, revision := backingChangeAttemptRef(view.Attempt.Attempt), view.Work.ReadRevision
	snapshot, err := owner.changes.Read(ctx, ref, revision)
	if err != nil || snapshot.Plan.Mode != change.Managed {
		return nil, err
	}
	scope, err := owner.changes.ReadInterruptedManagedPostgresStart(ctx, ref, revision, authorization.Identity())
	if err != nil || scope.DispatchRevision == 0 {
		return nil, err
	}
	input := scope.Inputs
	defer clear(input.Artifact)
	defer clear(input.Runtime)
	defer clear(input.PriorRuntime)
	defer clear(input.PriorAbsence)
	session, err := authorization.Conditions()
	if err != nil {
		return nil, err
	}
	guards, err := keyvalue.MergeExactGuards(scope.Conditions, session)
	if err != nil {
		return nil, err
	}
	if err := owner.changes.ConfirmGrantReplay(ctx, guards); err != nil {
		return nil, err
	}
	assignment, err := captureInterruptedManagedPostgresAssignment(scope.Forward, scope.Plan, scope.Cutover,
		scope.Authority, scope.AuthorityInput, scope.GrantRevision, scope.Candidate, input)
	if err != nil {
		return nil, err
	}
	return executionplan.EncodeInterruptedManagedPostgresStartDelivery(
		executionplan.InterruptedManagedPostgresStartScope{
			Forward: scope.Forward, Replacement: authorization.Identity(), GrantRevision: scope.GrantRevision,
			DispatchRevision: scope.DispatchRevision, AdmittedAt: scope.AdmittedAt,
			Fence: executionplan.PostgresRollbackFencedRuntime{
				ContainerID: scope.Fence.ContainerID,
				StartedAt:   scope.Fence.StartedAt,
				FinishedAt:  scope.Fence.FinishedAt,
				Storage:     scope.Fence.Storage,
			},
			PriorAbsence: scope.Authority.OriginalAbsence,
		},
		assignment,
	)
}

func (owner *InstanceRestoreWork) PrepareInterruptedManagedMissingPostgresStartDelivery(
	ctx context.Context,
	view workqueue.ResumeView,
	authorization agentregistration.WorkAuthorization,
) (*agentpb.BackingChangeManagedPostgresStartInterruptedDelivery, *agentpb.BackingChangePostgresInterruptedAdoptedCleanupDelivery, error) {
	if view.Work.Task.Task.Action != workexecution.ActionRestore || view.Checkpoint.Record == nil ||
		view.Checkpoint.Record.Sequence != 7 || time.Now().Before(view.Attempt.Attempt.Deadline) {
		return nil, nil, nil
	}
	snapshot, err := owner.changes.Read(ctx, backingChangeAttemptRef(view.Attempt.Attempt), view.Work.ReadRevision)
	if err != nil || snapshot.Plan.Mode != change.Managed || snapshot.Plan.PriorAbsence == nil {
		return nil, nil, err
	}
	start, err := owner.PrepareInterruptedManagedPostgresStartDelivery(ctx, view, authorization)
	if err != nil || start != nil {
		return start, nil, err
	}
	dormant, err := owner.PrepareInterruptedDormantDelivery(ctx, view, authorization, true)
	return nil, dormant, err
}

func captureInterruptedManagedPostgresAssignment(
	forward workexecution.Attempt,
	sealedPlan change.Plan,
	cutover change.Cutover,
	authority change.ManagedEndpointAuthority,
	authorityInput workexecution.Input,
	grantRevision int64,
	candidate executionplan.DormantBackingCandidate,
	input backingchange.InstanceInputs,
) (*agentpb.BackingChangeAssignment, error) {
	plan, reference, err := executionplan.CaptureBackingChangePlan(sealedPlan)
	if err != nil || reference != forward.Input {
		return nil, invalidBackingChangeCompletion()
	}
	progress, err := executionplan.CaptureBackingChangeProgress(sealedPlan, cutover, grantRevision)
	if err != nil {
		return nil, err
	}
	endpoint, sealed, err := executionplan.CaptureManagedEndpointAuthority(sealedPlan, authority)
	if err != nil || sealed.GetInputId() != authorityInput.ID ||
		hex.EncodeToString(sealed.GetSha256()) != authorityInput.SHA256 {
		return nil, invalidBackingChangeCompletion()
	}
	attempt, err := workexecution.EncodeAgentAttempt(forward)
	if err != nil {
		return nil, err
	}
	return &agentpb.BackingChangeAssignment{Attempt: attempt, Plan: plan, CutoverProgress: progress,
		RestoreArtifact: input.Artifact, RuntimeInput: input.Runtime, PriorRuntimeInput: input.PriorRuntime, PriorAbsenceInput: input.PriorAbsence,
		PendingGrantRevision: grantRevision, ManagedEndpointAuthority: endpoint, ManagedEndpointInput: sealed,
		VerifiedPostgresCandidate: executionplan.EncodeDormantBackingCandidate(candidate)}, nil
}

func (owner *InstanceRestoreWork) ReportInterruptedManagedPostgresStart(
	ctx context.Context,
	authorization agentregistration.WorkAuthorization,
	wire *agentpb.BackingChangeManagedPostgresStartInterruptedReport,
) (*agentpb.BackingChangeManagedPostgresStartInterruptedAck, error) {
	if wire.GetNeverStarted() != nil {
		return owner.reportInterruptedManagedPostgresNeverStarted(ctx, authorization, wire)
	}
	scope, started, observedAt, err := executionplan.OpenInterruptedManagedPostgresStartReport(
		wire,
		authorization.Identity(),
	)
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
	prepared, err := owner.changes.PrepareInterruptedManagedPostgresStartedReceipt(
		ctx,
		backingChangeAttemptRef(attempt),
		view.Work.ReadRevision,
		scope,
		backingchange.PostgresCandidateEnabledRequest{
			GrantRevision: scope.GrantRevision, DispatchRevision: scope.DispatchRevision, ObservedAt: observedAt, Started: started,
		},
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
	ack, err := executionplan.EncodeInterruptedManagedPostgresStartAck(wire, prepared.Receipt, revision)
	if err != nil {
		return nil, err
	}
	view, err = retained.ReadResult(ctx, owner.queue, scope.Forward.TaskID, scope.Forward.WorkItemID, scope.Forward.ID)
	if err != nil {
		return nil, err
	}
	ack.EndpointDelivery, err = owner.PrepareInterruptedManagedEndpointDelivery(ctx, view, authorization)
	if err != nil {
		return nil, err
	}
	return ack, nil
}

func (owner *InstanceRestoreWork) reportInterruptedManagedPostgresNeverStarted(ctx context.Context,
	authorization agentregistration.WorkAuthorization, wire *agentpb.BackingChangeManagedPostgresStartInterruptedReport,
) (*agentpb.BackingChangeManagedPostgresStartInterruptedAck, error) {
	scope, candidate, observed, err := executionplan.OpenInterruptedManagedPostgresNeverStartedReport(
		wire,
		authorization.Identity(),
	)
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
	if view.CurrentExecutor || view.Work.Task.Task.Action != workexecution.ActionRestore ||
		view.Work.Item.Item.Operation != workexecution.BackingChange {
		return nil, invalidBackingChangeCompletion()
	}
	prepared, err := owner.changes.PrepareInterruptedManagedPostgresNeverStarted(
		ctx,
		backingChangeAttemptRef(view.Attempt.Attempt),
		view.Work.ReadRevision,
		scope,
		candidate,
		observed,
		time.Now().UTC(),
	)
	if err != nil {
		return nil, err
	}
	defer keyvalue.ClearMutationValues(prepared.Change.Mutations)
	session, err := authorization.Conditions()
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
	ack := &agentpb.BackingChangeManagedPostgresStartInterruptedAck{Accepted: wire, ReceiptRevision: revision}
	if _, _, err := executionplan.OpenInterruptedManagedPostgresStartAck(ack, wire, scope.Replacement); err != nil {
		return nil, err
	}
	return ack, nil
}
