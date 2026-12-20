package backingservices

import (
	"context"
	"time"

	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/agentregistration"
	"github.com/AlanD20/groundplane/internal/infra/etcd/backingchange"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

func encodeOriginalRetirementGrant(grant backingchange.PreparedPostgresOriginalRecoveryRetirement,
	revision int64, dispatch bool,
) *agentpb.BackingChangePostgresOriginalRetirementGrant {
	return executionplan.EncodeInterruptedPostgresOriginalRetirementGrant(
		executionplan.InterruptedPostgresOriginalRetirementGrant{
			InspectionRevision: grant.InspectionRevision, RetirementRevision: revision, GrantedAt: grant.RecordedAt, Dispatch: dispatch,
			CandidateRestartPolicy: grant.Observation.CandidateRestartPolicy, ObservedAt: grant.Observation.ObservedAt,
		},
	)
}

func (owner *InstanceRestoreWork) readInterruptedOriginalRetirement(
	ctx context.Context,
	ref backingchange.AttemptRef,
	read int64,
	authorization agentregistration.WorkAuthorization,
	session []keyvalue.Condition,
) (*agentpb.BackingChangePostgresOriginalRetirementGrant, error) {
	grant, err := owner.changes.ReadInterruptedPostgresOriginalRecoveryRetirement(
		ctx,
		ref,
		read,
		authorization.Identity(),
	)
	if err != nil {
		return nil, err
	}
	revision, err := owner.commitInstanceCheckpoint(
		ctx,
		grant.Change,
		session,
		grant.InspectionRevision,
		grant.ReplayRevision,
	)
	if err != nil {
		return nil, err
	}
	return encodeOriginalRetirementGrant(grant, revision, false), nil
}

func (owner *InstanceRestoreWork) ReportInterruptedOriginalRetired(ctx context.Context,
	authorization agentregistration.WorkAuthorization, report *agentpb.BackingChangePostgresOriginalRetiredReport,
) (*agentpb.BackingChangePostgresOriginalRetiredAck, error) {
	session, err := authorization.Conditions()
	if err != nil {
		return nil, err
	}
	scope, observed, err := executionplan.OpenInterruptedPostgresOriginalRetiredReport(report, authorization.Identity())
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
	fence := observed.Original
	prepared, err := owner.changes.PrepareInterruptedPostgresOriginalRecoveryRetired(
		ctx,
		backingChangeAttemptRef(view.Attempt.Attempt),
		view.Work.ReadRevision,
		authorization.Identity(),
		backingchange.InterruptedPostgresOriginalCandidateRetired{
			Original: backingchange.PostgresFencePresent{
				ContainerID:     fence.ContainerID,
				Status:          "exited",
				RestartDisabled: true,
				StartedAt:       fence.StartedAt,
				FinishedAt:      fence.FinishedAt,
				Storage:         fence.Data,
			},
			Candidate: observed.Candidate,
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
		observed.Candidate.CleanupRevision,
		prepared.ReplayRevision,
	)
	if err != nil {
		return nil, err
	}
	ack, err := executionplan.EncodeInterruptedPostgresOriginalRetiredAck(report, revision)
	if err != nil {
		return nil, err
	}
	snapshot, err := owner.readInterruptedOriginalAttempt(ctx, scope.Forward)
	if err != nil {
		return nil, err
	}
	ack.Restart, err = owner.readInterruptedOriginalRestartDelivery(
		ctx,
		backingChangeAttemptRef(snapshot.Attempt.Attempt),
		snapshot.Work.ReadRevision,
		authorization,
		session,
		ack.GetScope(),
	)
	if err != nil {
		return nil, err
	}
	return ack, nil
}
