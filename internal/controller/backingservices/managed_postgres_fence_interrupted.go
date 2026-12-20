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
)

func (owner *InstanceRestoreWork) PrepareInterruptedManagedPostgresFenceDelivery(
	ctx context.Context,
	view workqueue.ResumeView,
	authorization agentregistration.WorkAuthorization,
) (*agentpb.BackingChangeManagedPostgresFenceInterruptedDelivery, error) {
	if view.Work.Task.Task.Action != workexecution.ActionRestore || view.Checkpoint.Record == nil ||
		view.Checkpoint.Record.Sequence != 3 {
		return nil, nil
	}
	ref, revision := backingChangeAttemptRef(view.Attempt.Attempt), view.Work.ReadRevision
	snapshot, err := owner.changes.Read(ctx, ref, revision)
	if err != nil || snapshot.Plan.Mode != change.Managed {
		return nil, err
	}
	replacement := authorization.Identity()
	scope, err := owner.changes.ReadInterruptedManagedPostgresFence(ctx, ref, revision, replacement)
	if err != nil || scope.DisableRevision == 0 && scope.ShutdownRevision == 0 {
		return nil, err
	}
	input := scope.Inputs
	defer clear(input.Artifact)
	defer clear(input.Runtime)
	defer clear(input.PriorRuntime)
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
	return executionplan.EncodeInterruptedManagedPostgresFenceDelivery(
		executionplan.InterruptedManagedPostgresFenceScope{
			Forward: scope.Forward, Replacement: replacement, GrantRevision: scope.GrantRevision,
			DisableRevision: scope.DisableRevision, DisableAt: scope.DisableAt,
			ShutdownRevision: scope.ShutdownRevision, ShutdownAt: scope.ShutdownAt,
			ShutdownExpiresAt: scope.ShutdownExpiresAt,
		},
		assignment,
	)
}

func (owner *InstanceRestoreWork) DispatchInterruptedManagedPostgresFenceShutdown(ctx context.Context,
	authorization agentregistration.WorkAuthorization, wire *agentpb.BackingChangeManagedPostgresFenceShutdownRequest,
) (*agentpb.BackingChangeManagedPostgresFenceShutdownAck, error) {
	replacement := authorization.Identity()
	scope, observedAt, err := executionplan.OpenInterruptedManagedPostgresFenceShutdownRequest(wire, replacement)
	if err != nil {
		return nil, err
	}
	retained, err := authorization.ForReceipt(scope.Forward.Executor)
	if err != nil {
		return nil, err
	}
	view, err := owner.readInterruptedManagedPostgresFenceResult(ctx, retained, scope.Forward)
	if err != nil {
		return nil, err
	}
	if view.Checkpoint.Record == nil || view.Checkpoint.Record.Sequence != 3 ||
		view.Checkpoint.Revision != scope.GrantRevision {
		return nil, invalidBackingChangeCompletion()
	}
	session, err := authorization.Conditions()
	if err != nil {
		return nil, err
	}
	prepared, err := owner.changes.PrepareInterruptedManagedPostgresFenceShutdown(
		ctx,
		backingChangeAttemptRef(view.Attempt.Attempt),
		view.Work.ReadRevision,
		replacement,
		scope.DisableRevision,
		scope.DisableAt,
		observedAt,
		time.Now().UTC(),
	)
	if err != nil {
		return nil, err
	}
	revision, err := owner.commitInstanceCheckpoint(
		ctx,
		prepared.Change,
		session,
		scope.DisableRevision,
		prepared.ReplayRevision,
	)
	if err != nil {
		return nil, err
	}
	view, err = owner.readInterruptedManagedPostgresFenceResult(ctx, retained, scope.Forward)
	if err != nil {
		return nil, err
	}
	readback, err := owner.PrepareInterruptedManagedPostgresFenceDelivery(ctx, view, authorization)
	if err != nil {
		return nil, err
	}
	if readback.GetScope().GetShutdownRevision() != revision || revision <= scope.DisableRevision {
		executionplan.ClearInterruptedManagedPostgresFenceDelivery(readback)
		return nil, invalidBackingChangeCompletion()
	}
	ack, err := executionplan.EncodeInterruptedManagedPostgresFenceShutdownAck(
		wire,
		prepared.ReplayRevision == 0,
		readback,
	)
	if err != nil {
		executionplan.ClearInterruptedManagedPostgresFenceDelivery(readback)
	}
	return ack, err
}

func (owner *InstanceRestoreWork) ReportInterruptedManagedPostgresFence(
	ctx context.Context,
	authorization agentregistration.WorkAuthorization,
	wire *agentpb.BackingChangeManagedPostgresFenceInterruptedReport,
) (*agentpb.BackingChangeManagedPostgresFenceInterruptedAck, error) {
	replacement := authorization.Identity()
	scope, observation, err := executionplan.OpenInterruptedManagedPostgresFenceReport(wire, replacement)
	if err != nil {
		return nil, err
	}
	retained, err := authorization.ForReceipt(scope.Forward.Executor)
	if err != nil {
		return nil, err
	}
	view, err := owner.readInterruptedManagedPostgresFenceResult(ctx, retained, scope.Forward)
	if err != nil {
		return nil, err
	}
	session, err := authorization.Conditions()
	if err != nil {
		return nil, err
	}
	original := observation.Original
	prepared, err := owner.changes.PrepareInterruptedManagedPostgresFenceReceipt(
		ctx,
		backingChangeAttemptRef(view.Attempt.Attempt),
		view.Work.ReadRevision,
		replacement,
		backingchange.InterruptedManagedPostgresFenceReadback{
			ShutdownRevision: scope.ShutdownRevision, ShutdownAt: scope.ShutdownAt,
			ShutdownExpiresAt: scope.ShutdownExpiresAt,
			Request: backingchange.PostgresFenceReceiptRequest{
				GrantRevision: scope.GrantRevision, ObservedAt: observation.ObservedAt,
				Present: &backingchange.PostgresFencePresent{
					ContainerID:     original.ContainerID,
					StartedAt:       original.StartedAt,
					FinishedAt:      original.FinishedAt,
					Storage:         original.Storage,
					Status:          "exited",
					RestartDisabled: true,
				},
			},
			Route: observation.Route, ConfigSHA256: observation.ConfigSHA256,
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
		scope.ShutdownRevision,
		prepared.ReplayRevision,
	)
	if err != nil {
		return nil, err
	}
	view, err = retained.ReadResult(ctx, owner.queue, scope.Forward.TaskID, scope.Forward.WorkItemID, scope.Forward.ID)
	if err != nil {
		return nil, err
	}
	next, err := owner.PrepareManagedPostgresOriginalRecoveryDelivery(ctx, view, authorization)
	if err != nil {
		return nil, err
	}
	ack, err := executionplan.EncodeInterruptedManagedPostgresFenceAck(wire, prepared.Receipt, revision, next)
	if err != nil {
		executionplan.ClearManagedPostgresOriginalDelivery(next)
	}
	return ack, err
}

func (owner *InstanceRestoreWork) readInterruptedManagedPostgresFenceResult(
	ctx context.Context,
	retained agentregistration.WorkAuthorization,
	forward workexecution.Attempt,
) (workqueue.ResumeView, error) {
	view, err := retained.ReadResult(ctx, owner.queue, forward.TaskID, forward.WorkItemID, forward.ID)
	if err != nil {
		return workqueue.ResumeView{}, err
	}
	attempt := view.Attempt.Attempt
	if view.CurrentExecutor || view.Work.Task.Task.Action != workexecution.ActionRestore ||
		view.Work.Item.Item.Operation != workexecution.BackingChange ||
		!workexecution.SameAssignment(forward, attempt) ||
		forward.StartedAt == nil ||
		attempt.StartedAt == nil ||
		!attempt.StartedAt.Equal(*forward.StartedAt) {
		return workqueue.ResumeView{}, invalidBackingChangeCompletion()
	}
	return view, nil
}
