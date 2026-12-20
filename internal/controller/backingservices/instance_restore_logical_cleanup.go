package backingservices

import (
	"context"
	"time"

	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/agentregistration"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

func (owner *InstanceRestoreWork) GrantInterruptedLogicalCleanup(
	ctx context.Context,
	authorization agentregistration.WorkAuthorization,
	request *agentpb.BackingChangePostgresLogicalCleanupRequest,
) (*agentpb.BackingChangePostgresLogicalCleanupGrant, error) {
	session, err := authorization.Conditions()
	if err != nil {
		return nil, err
	}
	actor := authorization.Identity()
	claimed, err := executionplan.OpenInterruptedPostgresLogicalCleanupRequest(request, actor)
	if err != nil {
		return nil, err
	}
	view, err := owner.readLogicalCleanupResume(ctx, claimed)
	if err != nil {
		return nil, err
	}
	ref, revision, at := backingChangeAttemptRef(view.Attempt.Attempt), view.Work.ReadRevision, time.Now().UTC()
	scope, err := owner.changes.ReadInterruptedPostgresLogicalCandidate(ctx, ref, revision, actor, at)
	if err != nil {
		return nil, err
	}
	defer clear(scope.RestoreArtifact)
	defer clear(scope.RuntimeInput)
	defer clear(scope.PriorRuntime)
	wire := request.GetScope()
	if wire.GetCandidateGrantRevision() != scope.CandidateGrantRevision ||
		wire.GetLaunchRevision() != scope.LaunchRevision ||
		wire.GetImportRevision() != scope.ImportRevision {
		return nil, invalidLogicalInterruptionReport()
	}
	prepared, err := owner.changes.PrepareInterruptedPostgresLogicalCleanup(
		ctx, ref, revision, actor, request.GetObservationRevision(), at)
	if err != nil {
		return nil, err
	}
	committed, err := owner.commitInstanceCheckpoint(
		ctx,
		prepared.Change,
		session,
		scope.ObservationRevision,
		prepared.ReplayRevision,
	)
	if err != nil {
		return nil, err
	}
	grant := prepared.Grant
	return &agentpb.BackingChangePostgresLogicalCleanupGrant{Request: proto.CloneOf(request), GrantRevision: committed,
		AdmittedAtUnixNano: grant.AdmittedAt.UnixNano(), ExpiresAtUnixNano: grant.ExpiresAt.UnixNano(), Replay: grant.Replay}, nil
}

func (owner *InstanceRestoreWork) reportInterruptedLogicalCleanup(
	ctx context.Context,
	authorization agentregistration.WorkAuthorization,
	report *agentpb.BackingChangePostgresLogicalInterruptionReport,
) (*agentpb.BackingChangePostgresLogicalInterruptionAck, error) {
	session, err := authorization.Conditions()
	if err != nil {
		return nil, err
	}
	actor := authorization.Identity()
	claimed, final, err := executionplan.OpenInterruptedPostgresLogicalCleanupResult(report, actor)
	if err != nil {
		return nil, err
	}
	view, err := owner.readLogicalCleanupResume(ctx, claimed)
	if err != nil {
		return nil, err
	}
	wire := report.GetScope()
	prepared, err := owner.changes.PrepareInterruptedPostgresLogicalCleanupResult(
		ctx, backingChangeAttemptRef(view.Attempt.Attempt), view.Work.ReadRevision, actor, final,
		wire.GetCandidateGrantRevision(), wire.GetImportRevision(), time.Now().UTC())
	if err != nil {
		return nil, err
	}
	result, err := owner.commitInstanceCheckpoint(
		ctx,
		prepared.Change,
		session,
		final.GrantRevision,
		prepared.ReplayRevision,
	)
	if err != nil {
		return nil, err
	}
	return &agentpb.BackingChangePostgresLogicalInterruptionAck{Scope: proto.CloneOf(wire), ObservationRevision: result,
		CleanupGrantRevision: final.GrantRevision}, nil
}

func (owner *InstanceRestoreWork) readLogicalCleanupResume(
	ctx context.Context,
	claimed workexecution.Attempt,
) (workqueue.ResumeView, error) {
	view, err := owner.queue.ReadResume(ctx, claimed.TaskID, claimed.WorkItemID, claimed.ID, claimed.Executor)
	if err != nil {
		return workqueue.ResumeView{}, err
	}
	forward := view.Attempt.Attempt
	if forward.StartedAt == nil || !workexecution.SameAssignment(claimed, forward) ||
		!forward.StartedAt.Equal(*claimed.StartedAt) ||
		view.Work.Item.Item.Operation != workexecution.BackingChange {
		return workqueue.ResumeView{}, invalidLogicalInterruptionReport()
	}
	return view, nil
}
