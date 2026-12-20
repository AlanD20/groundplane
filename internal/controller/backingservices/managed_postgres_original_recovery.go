package backingservices

import (
	"context"
	"encoding/hex"
	"time"

	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/agentregistration"
	ledger "github.com/AlanD20/groundplane/internal/infra/etcd/backingchange"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

func (owner *InstanceRestoreWork) PrepareManagedPostgresOriginalRecoveryDelivery(
	ctx context.Context,
	view workqueue.ResumeView,
	authorization agentregistration.WorkAuthorization,
) (*agentpb.BackingChangeManagedPostgresOriginalDelivery, error) {
	record := view.Checkpoint.Record
	if view.Work.Task.Task.Action != workexecution.ActionRestore || record == nil || record.Sequence < 4 ||
		record.Sequence > 7 {
		return nil, nil
	}
	resume, err := owner.changes.ReadManagedPostgresOriginalRecoveryDelivery(
		ctx,
		backingChangeAttemptRef(view.Attempt.Attempt),
		view.Work.ReadRevision,
		authorization.Identity(),
		time.Now().UTC(),
	)
	if err != nil || resume.Recovery.PhaseRevision == 0 {
		return nil, err
	}
	recovery, input := resume.Recovery, resume.Recovery.Inputs
	defer clear(input.Artifact)
	defer clear(input.Runtime)
	defer clear(input.PriorRuntime)
	defer clear(resume.Artifact)
	session, err := authorization.Conditions()
	if err != nil {
		return nil, err
	}
	guards, err := keyvalue.MergeExactGuards(resume.Conditions, session)
	if err != nil {
		return nil, err
	}
	if err := owner.changes.ConfirmGrantReplay(ctx, guards); err != nil {
		return nil, err
	}
	plan, reference, err := executionplan.CaptureBackingChangePlan(recovery.Plan)
	if err != nil || reference != recovery.Forward.Input {
		return nil, invalidBackingChangeCompletion()
	}
	var pendingRevision int64
	if recovery.Cutover.Pending != nil {
		pendingRevision = recovery.PhaseRevision
	}
	progress, err := executionplan.CaptureBackingChangeProgress(recovery.Plan, recovery.Cutover, pendingRevision)
	if err != nil {
		return nil, err
	}
	endpoint, sealed, err := executionplan.CaptureManagedEndpointAuthority(recovery.Plan, recovery.Authority)
	if err != nil || sealed.GetInputId() != recovery.AuthorityInput.ID ||
		hex.EncodeToString(sealed.GetSha256()) != recovery.AuthorityInput.SHA256 {
		return nil, invalidBackingChangeCompletion()
	}
	attempt, err := workexecution.EncodeAgentAttempt(recovery.Forward)
	if err != nil {
		return nil, err
	}
	delivery := executionplan.ManagedPostgresOriginalDelivery{
		Scope: executionplan.ManagedPostgresOriginalScope{
			Forward:                recovery.Forward,
			Replacement:            authorization.Identity(),
			VerifiedRevision:       recovery.VerifiedRevision,
			CandidateGrantRevision: recovery.CandidateGrant,
			FenceRevision:          recovery.FenceRevision,
			PhaseRevision:          recovery.PhaseRevision,
			Fence:                  managedOriginalRecoveryFence(recovery.Fenced),
			FenceShutdownAt:        recovery.FenceShutdownAt,
			FenceExpiresAt:         recovery.FenceExpiresAt,
		},
		Assignment: &agentpb.BackingChangeAssignment{Attempt: attempt, Plan: plan, CutoverProgress: progress,
			RestoreArtifact: input.Artifact, RuntimeInput: input.Runtime, PriorRuntimeInput: input.PriorRuntime,
			PendingGrantRevision: pendingRevision, ManagedEndpointAuthority: endpoint, ManagedEndpointInput: sealed,
			VerifiedPostgresCandidate: executionplan.EncodeDormantBackingCandidate(recovery.Candidate)},
	}
	if resume.Resume.RetiredRevision == 0 {
		delivery.Stage, delivery.PrivateLaunch = executionplan.ManagedPostgresOriginalRetireCandidate, resume.Private.Launch
		delivery.PrivateLaunchRevision, delivery.PrivateShutdown = resume.Private.LaunchRevision, resume.Private.Shutdown
	} else {
		switch {
		case resume.Resume.PolicyRevision > 0:
			delivery.Stage = executionplan.ManagedPostgresOriginalPublishStage
		case resume.Resume.RunningRevision > 0:
			delivery.Stage = executionplan.ManagedPostgresOriginalRestorePolicy
		default:
			delivery.Stage = executionplan.ManagedPostgresOriginalRestartOriginal
		}
		delivery.OriginalArtifact = resume.Artifact
		delivery.Resume, err = executionplan.EncodeManagedPostgresOriginalBody(resume.Resume)
		if err != nil {
			return nil, err
		}
		defer clear(delivery.Resume)
	}
	return executionplan.EncodeManagedPostgresOriginalDelivery(delivery)
}

func (owner *InstanceRestoreWork) ReportManagedPostgresOriginalRecovery(
	ctx context.Context,
	authorization agentregistration.WorkAuthorization,
	wire *agentpb.BackingChangeManagedPostgresOriginalRequest,
) (*agentpb.BackingChangeManagedPostgresOriginalAck, error) {
	scope, err := executionplan.OpenManagedPostgresOriginalRequest(wire, authorization.Identity())
	if err != nil {
		return nil, err
	}
	retained, err := authorization.ForReceipt(scope.Forward.Executor)
	if err != nil {
		return nil, err
	}
	ref := backingChangeAttemptRef(scope.Forward)
	view, err := retained.ReadResult(ctx, owner.queue, ref.TaskID, ref.WorkID, ref.AttemptID)
	if err != nil {
		return nil, err
	}
	attempt := view.Attempt.Attempt
	if view.CurrentExecutor || view.Work.Task.Task.Action != workexecution.ActionRestore ||
		view.Work.Item.Item.Operation != workexecution.BackingChange ||
		!workexecution.SameAssignment(scope.Forward, attempt) ||
		attempt.StartedAt == nil ||
		!attempt.StartedAt.Equal(*scope.Forward.StartedAt) ||
		view.Checkpoint.Revision != scope.PhaseRevision {
		return nil, invalidBackingChangeCompletion()
	}
	session, err := authorization.Conditions()
	if err != nil {
		return nil, err
	}
	now := time.Now().UTC()
	if attempt.FinishedAt == nil {
		current, err := owner.changes.ReadManagedPostgresOriginalRecovery(
			ctx,
			ref,
			view.Work.ReadRevision,
			authorization.Identity(),
		)
		if err != nil {
			return nil, err
		}
		defer clear(current.Inputs.Artifact)
		defer clear(current.Inputs.Runtime)
		defer clear(current.Inputs.PriorRuntime)
		if current.VerifiedRevision != scope.VerifiedRevision ||
			current.CandidateGrant != scope.CandidateGrantRevision ||
			current.FenceRevision != scope.FenceRevision ||
			current.PhaseRevision != scope.PhaseRevision ||
			managedOriginalRecoveryFence(current.Fenced) != scope.Fence ||
			!current.FenceShutdownAt.Equal(scope.FenceShutdownAt) ||
			!current.FenceExpiresAt.Equal(scope.FenceExpiresAt) {
			return nil, invalidBackingChangeCompletion()
		}
	} else if wire.GetAction() != executionplan.ManagedPostgresOriginalPublish {
		return nil, invalidBackingChangeCompletion()
	}
	if wire.GetAction() == executionplan.ManagedPostgresOriginalPublish {
		report, err := executionplan.DecodeManagedPostgresOriginalBody[executionplan.ManagedOriginalPublishReport](
			wire.GetBody(),
		)
		if err != nil {
			return nil, err
		}
		revision, err := owner.changes.PublishManagedPostgresOriginal(
			ctx,
			ref,
			view.Work.ReadRevision,
			scope.Replacement,
			report.PolicyRevision,
			ledger.ManagedPostgresOriginalPolicyObservation(report.Observed),
			session,
			now,
		)
		if err != nil {
			return nil, err
		}
		return executionplan.EncodeManagedPostgresOriginalAck(wire, revision, nil, nil)
	}
	ack, err := owner.prepareManagedPostgresOriginalRecoveryReport(ctx, ref, view.Work.ReadRevision, scope, wire, now)
	if err != nil {
		return nil, err
	}
	revision, err := owner.commitInstanceCheckpoint(
		ctx,
		ack.receipt.Change,
		session,
		ack.minimumRevision,
		ack.receipt.ReplayRevision,
	)
	if err != nil {
		return nil, err
	}
	var next *agentpb.BackingChangeManagedPostgresOriginalDelivery
	if ack.next {
		view, err = retained.ReadResult(ctx, owner.queue, ref.TaskID, ref.WorkID, ref.AttemptID)
		if err != nil {
			return nil, err
		}
		next, err = owner.PrepareManagedPostgresOriginalRecoveryDelivery(ctx, view, authorization)
		if err != nil {
			return nil, err
		}
		defer executionplan.ClearManagedPostgresOriginalDelivery(next)
	}
	return ack.acknowledgement(wire, revision, next)
}

func managedOriginalRecoveryFence(present ledger.PostgresFencePresent) executionplan.PostgresRollbackFencedRuntime {
	return executionplan.PostgresRollbackFencedRuntime{ContainerID: present.ContainerID, StartedAt: present.StartedAt,
		FinishedAt: present.FinishedAt, Storage: present.Storage}
}

func managedOriginalRecoveryPresent(fence executionplan.PostgresRollbackFencedRuntime) ledger.PostgresFencePresent {
	return ledger.PostgresFencePresent{ContainerID: fence.ContainerID, Status: "exited", RestartDisabled: true,
		StartedAt: fence.StartedAt, FinishedAt: fence.FinishedAt, Storage: fence.Storage}
}
