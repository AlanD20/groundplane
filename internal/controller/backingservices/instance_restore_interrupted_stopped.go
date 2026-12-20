package backingservices

import (
	"context"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/agentregistration"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

func (owner *InstanceRestoreWork) PrepareInterruptedStoppedDelivery(ctx context.Context, view workqueue.ResumeView,
	authorization agentregistration.WorkAuthorization, inspectAdoption, managedReady bool,
) (*agentpb.BackingChangePostgresInterruptedStoppedCleanupDelivery, error) {
	if view.Work.Task.Task.Action != workexecution.ActionRestore || view.Checkpoint.Record == nil ||
		view.Checkpoint.Record.Sequence != 1 {
		return nil, nil
	}
	guards, err := authorization.Conditions()
	if err != nil {
		return nil, err
	}
	ref, read := backingChangeAttemptRef(view.Attempt.Attempt), view.Work.ReadRevision
	snapshot, err := owner.changes.Read(ctx, ref, read)
	if err != nil {
		return nil, err
	}
	managed := snapshot.Plan.Mode == backingchange.Managed
	if snapshot.Cutover.Pending == nil || snapshot.Cutover.Pending.Step != backingchange.VerifyCandidate ||
		snapshot.Plan.Mode != backingchange.Direct && (!managed || !managedReady) {
		return nil, nil
	}
	stopped, err := owner.changes.HasInterruptedPostgresStoppedCheckpoint(ctx, ref, read)
	if err != nil || !stopped {
		return nil, err
	}
	if !managed {
		observed, err := owner.changes.HasInterruptedPostgresAdoptedObservation(ctx, ref, read)
		if err != nil {
			return nil, err
		}
		if observed {
			if !inspectAdoption {
				return nil, invalidBackingChangeCompletion()
			}
			return owner.prepareInterruptedAdoptionRetirement(ctx, ref, read, authorization, guards)
		}
	}
	grant, err := owner.changes.PrepareInterruptedPostgresStoppedCleanup(
		ctx,
		ref,
		read,
		authorization.Identity(),
		time.Now().UTC(),
	)
	if err != nil || grant.ShutdownRevision == 0 {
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
		max(grant.ShutdownRevision, grant.TransferRevision, grant.PlacementRevision, grant.DormantRevision),
		grant.ReplayRevision,
	)
	if err != nil {
		return nil, err
	}
	return executionplan.EncodeInterruptedPostgresStoppedCleanupDelivery(
		executionplan.InterruptedPostgresStoppedCleanupDelivery{
			InterruptedPostgresCandidateCleanupDelivery: executionplan.InterruptedPostgresCandidateCleanupDelivery{
				Forward: grant.Forward, Replacement: grant.Replacement, Plan: grant.Plan, CandidateGrant: grant.CandidateGrant,
				CandidateGrantRevision: grant.CandidateGrantRevision, CleanupGrantRevision: revision, Launch: grant.Launch,
				LaunchRevision: grant.LaunchRevision, RestoreArtifact: grant.RestoreArtifact, RuntimeInput: grant.RuntimeInput, RecordedAt: grant.RecordedAt,
				ManagedEndpoint: grant.ManagedEndpoint, ManagedEndpointInput: grant.ManagedEndpointInput,
			},
			Shutdown: grant.Shutdown, ShutdownRevision: grant.ShutdownRevision, TransferRevision: grant.TransferRevision,
			PlacementRevision: grant.PlacementRevision, PlacementAdmittedAt: grant.PlacementAdmittedAt,
			DormantRevision: grant.DormantRevision, Dormant: grant.Dormant,
			PriorRuntime: grant.PriorRuntime, PriorAbsence: grant.PriorAbsence,
			InspectAdoption: !managed && inspectAdoption && grant.Plan.PriorRuntime != nil,
		},
	)
}

func (owner *InstanceRestoreWork) ReportInterruptedStoppedCleanup(
	ctx context.Context,
	authorization agentregistration.WorkAuthorization,
	report *agentpb.BackingChangePostgresInterruptedStoppedCleanupReport,
) (*agentpb.BackingChangePostgresInterruptedStoppedCleanupAck, error) {
	guards, err := authorization.Conditions()
	if err != nil {
		return nil, err
	}
	claimed, readback, err := executionplan.OpenInterruptedPostgresStoppedCleanupReport(
		report,
		authorization.Identity(),
	)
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
	prepared, err := owner.changes.PrepareInterruptedPostgresStoppedResult(
		ctx,
		backingChangeAttemptRef(view.Attempt.Attempt),
		view.Work.ReadRevision,
		authorization.Identity(),
		readback,
		time.Now().UTC(),
	)
	if err != nil {
		return nil, err
	}
	revision, err := owner.commitInstanceCheckpoint(ctx, prepared.Change, guards,
		max(readback.CleanupGrantRevision, readback.RetirementRevision), prepared.ReplayRevision)
	if err != nil {
		return nil, err
	}
	return executionplan.EncodeInterruptedPostgresStoppedCleanupAck(report, revision)
}

func (owner *InstanceRestoreWork) DispatchInterruptedManagedPostgresStorageRetirement(
	ctx context.Context,
	authorization agentregistration.WorkAuthorization,
	request *agentpb.BackingChangeManagedPostgresStorageRetirementRequest,
) (*agentpb.BackingChangeManagedPostgresStorageRetirementAck, error) {
	guards, err := authorization.Conditions()
	if err != nil {
		return nil, err
	}
	replacement := authorization.Identity()
	claimed, storage, observedAt, err := executionplan.OpenInterruptedManagedPostgresStorageRetirementRequest(
		request,
		replacement,
	)
	if err != nil {
		return nil, err
	}
	view, err := owner.queue.ReadResume(ctx, claimed.TaskID, claimed.WorkItemID, claimed.ID, claimed.Executor)
	if err != nil {
		return nil, err
	}
	if !workexecution.SameAssignment(claimed, view.Attempt.Attempt) ||
		view.Work.Item.Item.Operation != workexecution.BackingChange ||
		view.Work.Task.Task.Action != workexecution.ActionRestore ||
		view.Checkpoint.Record == nil ||
		view.Checkpoint.Record.Sequence != 1 ||
		view.Checkpoint.Revision != request.GetScope().GetCandidateGrantRevision() {
		return nil, invalidBackingChangeCompletion()
	}
	cleanupRevision := request.GetScope().GetCleanupGrantRevision()
	prepared, err := owner.changes.PrepareInterruptedManagedPostgresStorageRetirement(
		ctx,
		backingChangeAttemptRef(view.Attempt.Attempt),
		view.Work.ReadRevision,
		replacement,
		cleanupRevision,
		request.GetTransferRevision(),
		storage,
		observedAt,
		time.Now().UTC(),
	)
	if err != nil {
		return nil, err
	}
	if prepared.ShutdownRevision != request.GetShutdownRevision() ||
		prepared.PlacementRevision != request.GetPlacementRevision() ||
		prepared.CandidateGrantRevision != request.GetScope().GetCandidateGrantRevision() {
		return nil, invalidBackingChangeCompletion()
	}
	revision, err := owner.commitInstanceCheckpoint(
		ctx,
		prepared.Change,
		guards,
		cleanupRevision,
		prepared.ReplayRevision,
	)
	if err != nil {
		return nil, err
	}
	if prepared.Absent {
		return executionplan.EncodeInterruptedManagedPostgresStorageRetirementAck(
			request,
			0,
			backingchange.PostgresStorageIdentity{},
		)
	}
	return executionplan.EncodeInterruptedManagedPostgresStorageRetirementAck(request, revision, prepared.Storage)
}
