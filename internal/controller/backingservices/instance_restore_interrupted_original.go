package backingservices

import (
	"context"
	"time"

	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/agentregistration"
	"github.com/AlanD20/groundplane/internal/infra/etcd/backingchange"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

func (owner *InstanceRestoreWork) PrepareInterruptedOriginalRecoveryDelivery(
	ctx context.Context,
	view workqueue.ResumeView,
	authorization agentregistration.WorkAuthorization,
) (*agentpb.BackingChangePostgresOriginalRecoveryDelivery, error) {
	if view.Work.Task.Task.Action != workexecution.ActionRestore || view.Checkpoint.Record == nil ||
		view.Checkpoint.Record.Sequence != 7 {
		return nil, nil
	}
	ref, read := backingChangeAttemptRef(view.Attempt.Attempt), view.Work.ReadRevision
	consumed, err := owner.changes.HasInterruptedPostgresOriginalRecovery(ctx, ref, read)
	if err != nil || !consumed {
		return nil, err
	}
	granted, retired, err := owner.changes.InterruptedPostgresOriginalRetirementStatus(ctx, ref, read)
	if err != nil {
		return nil, err
	}
	session, err := authorization.Conditions()
	if err != nil {
		return nil, err
	}
	scope, err := owner.changes.ReadInterruptedPostgresOriginalRecovery(ctx, ref, read, authorization.Identity())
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
	progress, err := executionplan.CaptureBackingChangeProgress(scope.Plan, scope.Cutover, scope.EnableGrantRevision)
	if err != nil {
		return nil, err
	}
	identity, err := workexecution.EncodeAgentAttempt(scope.Forward)
	if err != nil {
		return nil, err
	}
	assignment := &agentpb.BackingChangeAssignment{Attempt: identity, Plan: plan, CutoverProgress: progress,
		RestoreArtifact: inputs.Artifact, RuntimeInput: inputs.Runtime, PriorRuntimeInput: inputs.PriorRuntime,
		PendingGrantRevision: scope.EnableGrantRevision, VerifiedPostgresCandidate: executionplan.EncodeDormantBackingCandidate(scope.Candidate)}
	fence := scope.FencedOriginal
	delivery, err := executionplan.EncodeInterruptedPostgresOriginalRecoveryDelivery(
		executionplan.InterruptedPostgresOriginalRecoveryScope{
			Forward: scope.Forward, Replacement: scope.Replacement, FenceRevision: scope.FenceRevision,
			FinalDataRevision: scope.FinalDataRevision, EnableGrantRevision: scope.EnableGrantRevision,
			StartDispatchRevision: scope.StartDispatchRevision, DispatchAdmittedAt: scope.DispatchAdmittedAt,
		},
		assignment,
		executionplan.PostgresOriginalRecoveryFence{
			ContainerID: fence.ContainerID, StartedAt: fence.StartedAt, FinishedAt: fence.FinishedAt, Data: fence.Storage,
		},
	)
	if err == nil && retired {
		delivery.Restart, err = owner.readInterruptedOriginalRestartDelivery(
			ctx,
			ref,
			read,
			authorization,
			session,
			delivery.GetScope(),
		)
		if err != nil || delivery.Restart == nil {
			executionplan.ClearInterruptedPostgresOriginalRecoveryDelivery(delivery)
			return nil, err
		}
		return delivery, nil
	}
	if err != nil || !granted {
		return delivery, err
	}
	retirement, err := owner.readInterruptedOriginalRetirement(ctx, ref, read, authorization, session)
	if err != nil {
		executionplan.ClearInterruptedPostgresOriginalRecoveryDelivery(delivery)
		return nil, err
	}
	delivery.Retirement = retirement
	return delivery, nil
}

func (owner *InstanceRestoreWork) ReportInterruptedOriginalRecovery(ctx context.Context,
	authorization agentregistration.WorkAuthorization, report *agentpb.BackingChangePostgresOriginalRecoveryReport,
) (*agentpb.BackingChangePostgresOriginalRecoveryAck, error) {
	session, err := authorization.Conditions()
	if err != nil {
		return nil, err
	}
	scope, observed, err := executionplan.OpenInterruptedPostgresOriginalRecoveryReport(
		report,
		authorization.Identity(),
	)
	if err != nil {
		return nil, err
	}
	claimed := scope.Forward
	view, err := owner.queue.ReadResume(ctx, claimed.TaskID, claimed.WorkItemID, claimed.ID, claimed.Executor)
	if err != nil {
		return nil, err
	}
	if !workexecution.SameAssignment(claimed, view.Attempt.Attempt) ||
		view.Work.Item.Item.Operation != workexecution.BackingChange || view.Work.Task.Task.Action != workexecution.ActionRestore {
		return nil, invalidBackingChangeCompletion()
	}
	ref := backingChangeAttemptRef(view.Attempt.Attempt)
	fence := observed.Original
	prepared, err := owner.changes.PrepareInterruptedPostgresOriginalRecoveryInspection(
		ctx,
		ref,
		view.Work.ReadRevision,
		authorization.Identity(),
		backingchange.InterruptedPostgresOriginalRecoveryObservation{
			FenceRevision: scope.FenceRevision, FinalDataRevision: scope.FinalDataRevision, EnableGrantRevision: scope.EnableGrantRevision,
			StartDispatchRevision: scope.StartDispatchRevision, DispatchAdmittedAt: scope.DispatchAdmittedAt,
			Original: backingchange.PostgresFencePresent{
				ContainerID:     fence.ContainerID,
				Status:          "exited",
				RestartDisabled: true,
				StartedAt:       fence.StartedAt,
				FinishedAt:      fence.FinishedAt,
				Storage:         fence.Data,
			},
			Candidate: observed.Candidate, CandidateNeverStarted: observed.CandidateNeverStarted,
			CandidateRestartPolicy: observed.CandidateRestartPolicy, CandidateEndpointAbsent: observed.CandidateEndpointAbsent,
			ObservedAt: observed.ObservedAt,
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
		scope.StartDispatchRevision,
		prepared.ReplayRevision,
	)
	if err != nil {
		return nil, err
	}
	ack, err := executionplan.EncodeInterruptedPostgresOriginalRecoveryAck(report, revision)
	if err != nil {
		return nil, err
	}
	snapshot, err := owner.queue.ReadResume(ctx, claimed.TaskID, claimed.WorkItemID, claimed.ID, claimed.Executor)
	if err != nil {
		return nil, err
	}
	grant, err := owner.changes.PrepareInterruptedPostgresOriginalRecoveryRetirement(
		ctx,
		ref,
		snapshot.Work.ReadRevision,
		authorization.Identity(),
		revision,
		time.Now().UTC(),
	)
	if err != nil {
		return nil, err
	}
	retirement, err := owner.commitInstanceCheckpoint(ctx, grant.Change, session, revision, grant.ReplayRevision)
	if err != nil {
		return nil, err
	}
	ack.Retirement = encodeOriginalRetirementGrant(grant, retirement, grant.ReplayRevision == 0)
	return ack, nil
}
