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
	"google.golang.org/protobuf/proto"
)

// PrepareInterruptedLogicalCandidateDelivery selects recovery using the durable
// launch boundary. An unlaunched stage must be retired before Work is released.
func (owner *InstanceRestoreWork) PrepareInterruptedLogicalCandidateDelivery(
	ctx context.Context,
	view workqueue.ResumeView,
	authorization agentregistration.WorkAuthorization,
	managedCleanupReady bool,
) (*agentpb.ControllerMessage, bool, error) {
	if view.Work.Task.Task.Action != workexecution.ActionRestore || view.Checkpoint.Record == nil ||
		view.Checkpoint.Record.Sequence != 1 {
		return nil, false, nil
	}
	ref := backingChangeAttemptRef(view.Attempt.Attempt)
	revision := view.Work.ReadRevision
	snapshot, err := owner.changes.Read(ctx, ref, revision)
	if err != nil {
		return nil, false, err
	}
	if snapshot.Plan.Operation != backingchange.ReplaceWithDatabase || snapshot.Cutover.Pending == nil ||
		snapshot.Cutover.Pending.Step != backingchange.VerifyCandidate || len(snapshot.Cutover.Receipts) != 0 {
		return nil, false, nil
	}
	at := time.Now().UTC()
	if at.Before(view.Attempt.Attempt.Deadline) {
		return nil, true, nil
	}
	cleanup, err := owner.PrepareInterruptedCandidateDelivery(ctx, view, authorization, managedCleanupReady)
	if err != nil {
		return nil, true, err
	}
	if cleanup != nil {
		return &agentpb.ControllerMessage{
			Payload: &agentpb.ControllerMessage_BackingChangePostgresInterruptedCandidateCleanupDelivery{
				BackingChangePostgresInterruptedCandidateCleanupDelivery: cleanup,
			},
		}, true, nil
	}
	guards, err := authorization.Conditions()
	if err != nil {
		return nil, true, err
	}
	scope, err := owner.changes.ReadInterruptedPostgresLogicalCandidate(
		ctx,
		ref,
		revision,
		authorization.Identity(),
		at,
	)
	if err != nil {
		return nil, true, err
	}
	defer clear(scope.RestoreArtifact)
	defer clear(scope.RuntimeInput)
	defer clear(scope.PriorRuntime)
	if _, err := owner.commitInstanceCheckpoint(ctx, scope.Change, guards, scope.LaunchRevision, scope.ObservationRevision); err != nil {
		return nil, true, err
	}
	wire, err := executionplan.EncodeInterruptedPostgresLogicalCandidateDelivery(
		executionplan.InterruptedPostgresLogicalCandidateDelivery{
			Forward: scope.Forward, Replacement: scope.Replacement, Plan: scope.Plan, CandidateGrant: scope.CandidateGrant,
			CandidateGrantRevision: scope.CandidateGrantRevision, Launch: scope.Launch, LaunchRevision: scope.LaunchRevision,
			Import: scope.Import, ImportRevision: scope.ImportRevision, RestoreArtifact: scope.RestoreArtifact, RuntimeInput: scope.RuntimeInput,
			ManagedEndpoint: scope.ManagedEndpoint, ManagedEndpointInput: scope.ManagedEndpointInput,
			CleanupObservation: scope.Observation, CleanupObservationRevision: scope.ObservationRevision, PriorRuntime: scope.PriorRuntime,
		},
	)
	if err != nil {
		return nil, true, err
	}
	return &agentpb.ControllerMessage{
		Payload: &agentpb.ControllerMessage_BackingChangePostgresLogicalInterruptionDelivery{
			BackingChangePostgresLogicalInterruptionDelivery: wire,
		},
	}, true, nil
}

func (owner *InstanceRestoreWork) ReportInterruptedLogicalCandidate(
	ctx context.Context,
	authorization agentregistration.WorkAuthorization,
	report *agentpb.BackingChangePostgresLogicalInterruptionReport,
) (*agentpb.BackingChangePostgresLogicalInterruptionAck, error) {
	if report.GetCleanupGrantRevision() != 0 {
		return owner.reportInterruptedLogicalCleanup(ctx, authorization, report)
	}
	if len(report.GetSourceRecoveryKeySha256()) != 0 {
		return nil, invalidLogicalInterruptionReport()
	}
	guards, err := authorization.Conditions()
	if err != nil {
		return nil, err
	}
	actor := authorization.Identity()
	claimed, observed, err := executionplan.OpenInterruptedPostgresLogicalCandidateReport(report, actor)
	if err != nil {
		return nil, err
	}
	view, err := owner.queue.ReadResume(ctx, claimed.TaskID, claimed.WorkItemID, claimed.ID, claimed.Executor)
	if err != nil {
		return nil, err
	}
	forward, wire := view.Attempt.Attempt, report.GetScope()
	if forward.StartedAt == nil || !workexecution.SameAssignment(claimed, forward) ||
		!forward.StartedAt.Equal(*claimed.StartedAt) ||
		view.Work.Item.Item.Operation != workexecution.BackingChange {
		return nil, invalidLogicalInterruptionReport()
	}
	ref, revision, at := backingChangeAttemptRef(forward), view.Work.ReadRevision, time.Now().UTC()
	scope, err := owner.changes.ReadInterruptedPostgresLogicalCandidate(ctx, ref, revision, actor, at)
	if err != nil {
		return nil, err
	}
	defer clear(scope.RestoreArtifact)
	defer clear(scope.RuntimeInput)
	defer clear(scope.PriorRuntime)
	if wire.GetCandidateGrantRevision() != scope.CandidateGrantRevision ||
		wire.GetLaunchRevision() != scope.LaunchRevision ||
		wire.GetImportRevision() != scope.ImportRevision {
		return nil, invalidLogicalInterruptionReport()
	}
	prepared, err := owner.changes.PrepareInterruptedPostgresLogicalCandidateObservation(
		ctx,
		ref,
		revision,
		actor,
		observed,
		at,
	)
	if err != nil {
		return nil, err
	}
	result, err := owner.commitInstanceCheckpoint(
		ctx,
		prepared.Change,
		guards,
		max(scope.LaunchRevision, scope.ImportRevision),
		prepared.ReplayRevision,
	)
	if err != nil {
		return nil, err
	}
	return &agentpb.BackingChangePostgresLogicalInterruptionAck{
		Scope:               proto.CloneOf(wire),
		ObservationRevision: result,
	}, nil
}

func invalidLogicalInterruptionReport() error {
	return errs.New(
		errs.KindStateConflict,
		"interrupted logical PostgreSQL report differs from the original private launch",
	)
}
