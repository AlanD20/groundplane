package backingservices

import (
	"bytes"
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

func clearOriginalRestartMaterial(delivery backingchange.InterruptedPostgresOriginalRestartDelivery) {
	clear(delivery.OriginalArtifact)
	clear(delivery.Inputs.Artifact)
	clear(delivery.Inputs.Runtime)
	clear(delivery.Inputs.PriorRuntime)
	clear(delivery.Inputs.PriorAbsence)
}

func (owner *InstanceRestoreWork) readInterruptedOriginalRestartDelivery(
	ctx context.Context,
	ref backingchange.AttemptRef,
	read int64,
	authorization agentregistration.WorkAuthorization,
	session []keyvalue.Condition,
	scope *agentpb.BackingChangePostgresOriginalRecoveryScope,
) (*agentpb.BackingChangePostgresOriginalRestartDelivery, error) {
	delivery, err := owner.changes.ReadInterruptedPostgresOriginalRestart(ctx, ref, read, authorization.Identity())
	if err != nil {
		return nil, err
	}
	defer clearOriginalRestartMaterial(delivery)
	guards, err := keyvalue.MergeExactGuards(delivery.Conditions, session)
	if err != nil {
		return nil, err
	}
	if err := owner.changes.ConfirmGrantReplay(ctx, guards); err != nil {
		return nil, err
	}
	grant, err := owner.changes.ReadInterruptedPostgresOriginalRecoveryRetirement(
		ctx,
		ref,
		read,
		authorization.Identity(),
	)
	if err != nil {
		return nil, err
	}
	fence := delivery.Retired.Original
	retired, err := executionplan.EncodeInterruptedPostgresOriginalRetiredReport(
		scope,
		executionplan.InterruptedPostgresOriginalRetirementGrant{
			InspectionRevision: grant.InspectionRevision, RetirementRevision: grant.ReplayRevision, GrantedAt: grant.RecordedAt,
			CandidateRestartPolicy: grant.Observation.CandidateRestartPolicy, ObservedAt: grant.Observation.ObservedAt,
		},
		executionplan.InterruptedPostgresOriginalRetired{
			Original: executionplan.PostgresOriginalRecoveryFence{
				ContainerID: fence.ContainerID,
				StartedAt:   fence.StartedAt,
				FinishedAt:  fence.FinishedAt,
				Data:        fence.Storage,
			},
			Candidate: delivery.Retired.Candidate,
		},
	)
	if err != nil {
		return nil, err
	}
	var issued *agentpb.BackingChangePostgresOriginalRestartGrant
	if start := delivery.Issued; start != nil {
		request, err := executionplan.EncodeInterruptedPostgresOriginalRestartRequest(
			scope,
			executionplan.InterruptedPostgresOriginalRestartRequest{
				RetiredRevision: start.Request.RetiredRevision, OriginalArtifactSHA256: start.Request.OriginalArtifactSHA256,
				Original: executionplan.PostgresOriginalRecoveryFence{ContainerID: fence.ContainerID,
					StartedAt: fence.StartedAt, FinishedAt: fence.FinishedAt, Data: fence.Storage},
				ObservedAt: start.Request.ObservedAt,
			},
		)
		if err != nil {
			return nil, err
		}
		issued, err = executionplan.EncodeInterruptedPostgresOriginalRestartGrant(
			request,
			start.Revision,
			start.RecordedAt,
			start.ExpiresAt,
			true,
		)
		if err != nil {
			return nil, err
		}
	}
	wire := &agentpb.BackingChangePostgresOriginalRestartDelivery{
		OriginalAppliedArtifact: bytes.Clone(
			delivery.OriginalArtifact,
		), Retired: retired, RetiredRevision: delivery.RetiredRevision,
		Issued: issued,
	}
	running, err := owner.changes.HasInterruptedPostgresOriginalRunning(ctx, ref, read)
	if err != nil {
		executionplan.ClearInterruptedPostgresOriginalRestartDelivery(wire)
		return nil, err
	}
	if running {
		var settled bool
		wire.Policy, settled, err = owner.readInterruptedOriginalPolicyDelivery(
			ctx,
			ref,
			read,
			authorization,
			session,
			scope,
		)
		if err != nil || settled {
			executionplan.ClearInterruptedPostgresOriginalRestartDelivery(wire)
			return nil, err
		}
	}
	return wire, nil
}

func (owner *InstanceRestoreWork) ReportInterruptedOriginalRestart(ctx context.Context,
	authorization agentregistration.WorkAuthorization, request *agentpb.BackingChangePostgresOriginalRestartRequest,
) (*agentpb.BackingChangePostgresOriginalRestartGrant, error) {
	session, err := authorization.Conditions()
	if err != nil {
		return nil, err
	}
	scope, observed, err := executionplan.OpenInterruptedPostgresOriginalRestartRequest(
		request,
		authorization.Identity(),
	)
	if err != nil {
		return nil, err
	}
	view, err := owner.readInterruptedOriginalAttempt(ctx, scope.Forward)
	if err != nil {
		return nil, err
	}
	ref := backingChangeAttemptRef(view.Attempt.Attempt)
	material, err := owner.changes.ReadInterruptedPostgresOriginalRestart(
		ctx,
		ref,
		view.Work.ReadRevision,
		authorization.Identity(),
	)
	if err != nil {
		return nil, err
	}
	defer clearOriginalRestartMaterial(material)
	fence := observed.Original
	prepared, err := owner.changes.PrepareInterruptedPostgresOriginalRestart(
		ctx,
		ref,
		view.Work.ReadRevision,
		authorization.Identity(),
		backingchange.PostgresOriginalRestartRequest{
			RetiredRevision: observed.RetiredRevision, OriginalArtifactSHA256: observed.OriginalArtifactSHA256, CandidateAbsent: true,
			Original: backingchange.PostgresFencePresent{
				ContainerID:     fence.ContainerID,
				Status:          "exited",
				RestartDisabled: true,
				StartedAt:       fence.StartedAt,
				FinishedAt:      fence.FinishedAt,
				Storage:         fence.Data,
			},
			ObservedAt: observed.ObservedAt,
		},
		time.Now().UTC(),
	)
	if err != nil {
		return nil, err
	}
	prepared.Change.Conditions, err = backingchange.JoinPostgresCredentialReadConditions(
		prepared.Change.Conditions,
		material.Conditions,
	)
	if err != nil {
		keyvalue.ClearMutationValues(prepared.Change.Mutations)
		return nil, err
	}
	revision, err := owner.commitInstanceCheckpoint(
		ctx,
		prepared.Change,
		session,
		observed.RetiredRevision,
		prepared.ReplayRevision,
	)
	if err != nil {
		return nil, err
	}
	return executionplan.EncodeInterruptedPostgresOriginalRestartGrant(
		request,
		revision,
		prepared.RecordedAt,
		prepared.ExpiresAt,
		prepared.ReplayRevision != 0,
	)
}

func (owner *InstanceRestoreWork) ReportInterruptedOriginalRunning(ctx context.Context,
	authorization agentregistration.WorkAuthorization, report *agentpb.BackingChangePostgresOriginalRunningReport,
) (*agentpb.BackingChangePostgresOriginalRunningAck, error) {
	session, err := authorization.Conditions()
	if err != nil {
		return nil, err
	}
	scope, observed, err := executionplan.OpenInterruptedPostgresOriginalRunningReport(report, authorization.Identity())
	if err != nil {
		return nil, err
	}
	view, err := owner.readInterruptedOriginalAttempt(ctx, scope.Forward)
	if err != nil {
		return nil, err
	}
	prepared, err := owner.changes.PrepareInterruptedPostgresOriginalRunning(
		ctx,
		backingChangeAttemptRef(view.Attempt.Attempt),
		view.Work.ReadRevision,
		authorization.Identity(),
		backingchange.PostgresOriginalRunningReport{
			RetiredRevision: observed.RetiredRevision, StartRevision: observed.StartRevision, Original: observed.Original,
			StableAlias: observed.StableAlias, NetworkName: observed.NetworkName, ServerVersion: observed.ServerVersion,
			PostmasterStartedAt: observed.PostmasterStartedAt, ObservedAt: observed.ObservedAt,
			CandidateAbsent: true, Primary: true, RestartDisabled: true,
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
		observed.StartRevision,
		prepared.ReplayRevision,
	)
	if err != nil {
		return nil, err
	}
	snapshot, err := owner.readInterruptedOriginalAttempt(ctx, scope.Forward)
	if err != nil {
		return nil, err
	}
	policy, err := owner.changes.ReadInterruptedPostgresOriginalRecoveryPolicy(
		ctx,
		backingChangeAttemptRef(snapshot.Attempt.Attempt),
		snapshot.Work.ReadRevision,
		authorization.Identity(),
	)
	if err != nil {
		return nil, err
	}
	defer clearOriginalRestartMaterial(policy.InterruptedPostgresOriginalRestartDelivery)
	if policy.RunningRevision != revision {
		return nil, invalidBackingChangeCompletion()
	}
	if originalRecoveryPolicyDisabled(policy.RequiredPolicy.Name) {
		if err := owner.finishInterruptedOriginalRestoral(ctx, scope.Forward, authorization.Identity(), session, revision, revision); err != nil {
			return nil, err
		}
	}
	return executionplan.EncodeInterruptedPostgresOriginalRunningAck(report, revision, policy.RunningRecordedAt)
}

func (owner *InstanceRestoreWork) readInterruptedOriginalAttempt(ctx context.Context, claimed workexecution.Attempt) (
	workqueue.ResumeView, error,
) {
	view, err := owner.queue.ReadResume(ctx, claimed.TaskID, claimed.WorkItemID, claimed.ID, claimed.Executor)
	if err != nil {
		return workqueue.ResumeView{}, err
	}
	if !workexecution.SameAssignment(claimed, view.Attempt.Attempt) ||
		view.Work.Item.Item.Operation != workexecution.BackingChange || view.Work.Task.Task.Action != workexecution.ActionRestore {
		return workqueue.ResumeView{}, invalidBackingChangeCompletion()
	}
	return view, nil
}
