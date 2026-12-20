package backingservices

import (
	"context"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/agentregistration"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

// PrepareInterruptedCandidateDelivery recovers the first PostgreSQL effect
// while the candidate is still on its private restore stage.
func (owner *InstanceRestoreWork) PrepareInterruptedCandidateDelivery(ctx context.Context, view workqueue.ResumeView,
	authorization agentregistration.WorkAuthorization, managedReady bool,
) (*agentpb.BackingChangePostgresInterruptedCandidateCleanupDelivery, error) {
	if view.Work.Task.Task.Action != workexecution.ActionRestore || view.Checkpoint.Record == nil ||
		view.Checkpoint.Record.Sequence != 1 {
		return nil, nil
	}
	guards, err := authorization.Conditions()
	if err != nil {
		return nil, err
	}
	ref := backingChangeAttemptRef(view.Attempt.Attempt)
	snapshot, err := owner.changes.Read(ctx, ref, view.Work.ReadRevision)
	if err != nil {
		return nil, err
	}
	if snapshot.Cutover.Pending == nil || snapshot.Cutover.Pending.Step != backingchange.VerifyCandidate ||
		snapshot.Plan.Mode != backingchange.Direct && (snapshot.Plan.Mode != backingchange.Managed || !managedReady) {
		return nil, nil
	}
	grant, err := owner.changes.PrepareInterruptedPostgresCandidateCleanup(
		ctx,
		ref,
		view.Work.ReadRevision,
		authorization.Identity(),
		time.Now().UTC(),
	)
	if err != nil || grant.CandidateGrantRevision == 0 {
		return nil, err
	}
	defer clear(grant.RestoreArtifact)
	defer clear(grant.RuntimeInput)
	revision, err := owner.commitInstanceCheckpoint(
		ctx,
		grant.Change,
		guards,
		grant.CandidateGrantRevision,
		grant.ReplayRevision,
	)
	if err != nil {
		return nil, err
	}
	return executionplan.EncodeInterruptedPostgresCandidateCleanupDelivery(
		executionplan.InterruptedPostgresCandidateCleanupDelivery{
			Forward: grant.Forward, Replacement: grant.Replacement, Plan: grant.Plan, CandidateGrant: grant.CandidateGrant,
			CandidateGrantRevision: grant.CandidateGrantRevision, CleanupGrantRevision: revision, Launch: grant.Launch,
			LaunchRevision: grant.LaunchRevision, RestoreArtifact: grant.RestoreArtifact, RuntimeInput: grant.RuntimeInput, RecordedAt: grant.RecordedAt,
			ManagedEndpoint: grant.ManagedEndpoint, ManagedEndpointInput: grant.ManagedEndpointInput,
		},
	)
}

func (owner *InstanceRestoreWork) ReportInterruptedCandidateCleanup(
	ctx context.Context,
	authorization agentregistration.WorkAuthorization,
	report *agentpb.BackingChangePostgresInterruptedCandidateCleanupReport,
) (*agentpb.BackingChangePostgresInterruptedCandidateCleanupAck, error) {
	guards, err := authorization.Conditions()
	if err != nil {
		return nil, err
	}
	claimed, readback, err := executionplan.OpenInterruptedPostgresCandidateCleanupReport(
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
		view.Work.Item.Item.Operation != workexecution.BackingChange {
		return nil, errs.New(
			errs.KindStateConflict,
			"interrupted PostgreSQL cleanup report differs from the original assignment",
		)
	}
	prepared, err := owner.changes.PrepareInterruptedPostgresCandidateResult(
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
	revision, err := owner.commitInstanceCheckpoint(
		ctx,
		prepared.Change,
		guards,
		readback.CleanupGrantRevision,
		prepared.ReplayRevision,
	)
	if err != nil {
		return nil, err
	}
	return executionplan.EncodeInterruptedPostgresCandidateCleanupAck(report, revision)
}
