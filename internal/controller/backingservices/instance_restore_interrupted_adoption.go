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

func (owner *InstanceRestoreWork) ReportInterruptedAdoption(
	ctx context.Context,
	authorization agentregistration.WorkAuthorization,
	report *agentpb.BackingChangePostgresInterruptedAdoptedObservation,
) (*agentpb.BackingChangePostgresInterruptedStoppedCleanupDelivery, error) {
	guards, err := authorization.Conditions()
	if err != nil {
		return nil, err
	}
	claimed, observed, err := executionplan.OpenInterruptedPostgresAdoptedObservation(report, authorization.Identity())
	if err != nil {
		return nil, err
	}
	view, err := owner.queue.ReadResume(ctx, claimed.TaskID, claimed.WorkItemID, claimed.ID, claimed.Executor)
	if err != nil {
		return nil, err
	}
	if !workexecution.SameAssignment(claimed, view.Attempt.Attempt) ||
		view.Work.Item.Item.Operation != workexecution.BackingChange ||
		view.Work.Task.Task.Action != workexecution.ActionRestore {
		return nil, invalidBackingChangeCompletion()
	}
	prepared, err := owner.changes.PrepareInterruptedPostgresAdoptedObservation(
		ctx,
		backingChangeAttemptRef(view.Attempt.Attempt),
		view.Work.ReadRevision,
		authorization.Identity(),
		backingchange.InterruptedPostgresAdoptedObservation(observed),
		time.Now().UTC(),
	)
	if err != nil {
		return nil, err
	}
	if _, err := owner.commitInstanceCheckpoint(ctx, prepared.Change, guards, observed.InspectionGrantRevision, prepared.ReplayRevision); err != nil {
		return nil, err
	}
	snapshot, err := owner.queue.ReadResume(ctx, claimed.TaskID, claimed.WorkItemID, claimed.ID, claimed.Executor)
	if err != nil {
		return nil, err
	}
	return owner.prepareInterruptedAdoptionRetirement(ctx, backingChangeAttemptRef(snapshot.Attempt.Attempt),
		snapshot.Work.ReadRevision, authorization, guards)
}

func (owner *InstanceRestoreWork) prepareInterruptedAdoptionRetirement(
	ctx context.Context,
	ref backingchange.AttemptRef,
	read int64,
	authorization agentregistration.WorkAuthorization,
	guards []keyvalue.Condition,
) (*agentpb.BackingChangePostgresInterruptedStoppedCleanupDelivery, error) {
	grant, err := owner.changes.PrepareInterruptedPostgresAdoptedCleanup(
		ctx,
		ref,
		read,
		authorization.Identity(),
		time.Now().UTC(),
	)
	if err != nil {
		return nil, err
	}
	defer clear(grant.RestoreArtifact)
	defer clear(grant.RuntimeInput)
	defer clear(grant.PriorRuntime)
	defer clear(grant.PriorAbsence)
	revision, err := owner.commitInstanceCheckpoint(
		ctx,
		grant.Change,
		guards,
		grant.ObservationRevision,
		grant.ReplayRevision,
	)
	if err != nil {
		return nil, err
	}
	observed := executionplan.InterruptedPostgresAdoptedObservation(grant.Observation)
	return executionplan.EncodeInterruptedPostgresStoppedCleanupDelivery(
		executionplan.InterruptedPostgresStoppedCleanupDelivery{
			InterruptedPostgresCandidateCleanupDelivery: executionplan.InterruptedPostgresCandidateCleanupDelivery{
				Forward: grant.Forward, Replacement: grant.Replacement, Plan: grant.Plan, CandidateGrant: grant.CandidateGrant,
				CandidateGrantRevision: grant.CandidateGrantRevision, CleanupGrantRevision: revision, Launch: grant.Launch,
				LaunchRevision: grant.LaunchRevision, RestoreArtifact: grant.RestoreArtifact, RuntimeInput: grant.RuntimeInput, RecordedAt: grant.RecordedAt,
			},
			Shutdown: grant.Shutdown, ShutdownRevision: grant.ShutdownRevision, PriorRuntime: grant.PriorRuntime,
			Observation: &observed, ObservationRevision: grant.ObservationRevision,
		},
	)
}
