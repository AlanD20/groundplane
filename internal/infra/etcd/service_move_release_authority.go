package etcd

import (
	"context"

	"github.com/AlanD20/groundplane/internal/common/workexecution"
	domain "github.com/AlanD20/groundplane/internal/core/release"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/publicingress"
	"github.com/AlanD20/groundplane/internal/infra/etcd/releases"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"github.com/AlanD20/groundplane/internal/infra/serviceruntimerecord"
	"github.com/AlanD20/groundplane/pkg/errs"
)

type moveLaunchAuthority struct {
	state      publicingress.State
	runtime    int64
	projection int64
	conditions []keyvalue.Condition
}

// The destination has no local predecessor, but launching it requires the
// unchanged canonical source and the exact Task-owned ingress reservation.
func (ledger *ReleaseLedger) loadMoveLaunchAuthority(ctx context.Context,
	work workqueue.View, request DirectReleasePreparation,
) (moveLaunchAuthority, error) {
	task, item := work.Task.Task, work.Item.Item
	if item.TaskID != task.ID || item.Operation != workexecution.Release ||
		item.ID != request.Configuration.WorkItemID || item.TargetID != task.TargetID ||
		item.Placement != request.Configuration.Placement {
		return moveLaunchAuthority{}, invalidDirectReleaseMove()
	}
	return ledger.readMoveSourceAuthority(ctx, task, request, work.ReadRevision)
}

// MoveSourceConditions compares the exact held incumbent before publishing or
// authorizing destination prerequisites.
func (ledger *ReleaseLedger) MoveSourceConditions(ctx context.Context, task workexecution.Task,
	request DirectReleasePreparation, revision int64,
) ([]keyvalue.Condition, error) {
	authority, err := ledger.readMoveSourceAuthority(ctx, task, request, revision)
	return authority.conditions, err
}

func (ledger *ReleaseLedger) readMoveSourceAuthority(ctx context.Context, task workexecution.Task,
	request DirectReleasePreparation, revision int64,
) (moveLaunchAuthority, error) {
	var empty moveLaunchAuthority
	move := request.Move
	if move == nil || task.Action != workexecution.ActionMove || !request.matchesMoveTask(task) ||
		revision < request.Source.ReadRevision || request.Intent.OnFailure != domain.OnFailureSwitchBack {
		return empty, invalidDirectReleaseMove()
	}
	queue, err := workqueue.NewRepository(ledger.store)
	if err != nil {
		return empty, err
	}
	reservation, err := queue.RequireEnvironmentReservation(ctx, task, revision)
	if err != nil {
		return empty, err
	}
	state, err := publicingress.NewRepository(ledger.store).ReadAt(ctx, move.EdgeHostID, revision)
	if err != nil {
		return empty, err
	}
	if state.Pending != nil || state.Move == nil || *state.Move != move.Reservation ||
		!move.Reservation.MatchesSource(state) {
		return empty, errs.New(errs.KindStateConflict, "Move destination no longer owns the captured source ingress")
	}
	runtimes, err := ledger.LoadAcknowledgedServiceRuntimesAtRevision(
		ctx, task.Scope.EnvironmentID, []string{task.TargetID}, revision,
	)
	if err != nil {
		return empty, err
	}
	incumbent := runtimes[0]
	serving, err := ledger.ResolveServing(ctx, task.Scope.EnvironmentID, task.TargetID, revision)
	if err != nil {
		return empty, err
	}
	if incumbent.Revision <= 0 || incumbent.Revision > request.Source.ReadRevision || serving.ProjectionRevision <= 0 ||
		serving.IntentRevision <= 0 || serving.IntentRevision > request.Source.ReadRevision ||
		serving.ProjectionRevision > request.Source.ReadRevision ||
		incumbent.Record.Runtime.ReleaseID != move.Reservation.SourceReleaseID ||
		incumbent.Record.Source.Executor.HostID != move.Reservation.SourceHostID ||
		incumbent.Record.Configuration == nil || *incumbent.Record.Configuration != request.Configuration.Current ||
		serving.Projection.ServingReleaseID != move.Reservation.SourceReleaseID {
		return empty, errs.New(
			errs.KindStateConflict,
			"Move source runtime, configuration or Release projection changed",
		)
	}
	return moveLaunchAuthority{
		state: state, runtime: incumbent.Revision, projection: serving.ProjectionRevision,
		conditions: []keyvalue.Condition{
			reservation,
			{Key: publicingress.Key(move.EdgeHostID), ModRevision: state.Revision},
			{Key: serviceruntimerecord.Key(task.TargetID), ModRevision: incumbent.Revision},
			{Key: releases.ReleaseProjectionKey(task.TargetID), ModRevision: serving.ProjectionRevision},
			{
				Key:         releases.ReleaseIntentStagingKey("", move.Reservation.SourceReleaseID),
				ModRevision: serving.IntentRevision,
			},
		},
	}, nil
}
