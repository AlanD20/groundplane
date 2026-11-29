package releaseoperation

import (
	"context"
	"slices"
	"time"

	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/releaserender"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"github.com/AlanD20/groundplane/pkg/errs"
)

type MoveCompletion struct {
	ledger *etcd.ReleaseLedger
}

func NewMoveCompletion(ledger *etcd.ReleaseLedger) (*MoveCompletion, error) {
	if ledger == nil {
		return nil, errs.New(errs.KindInternal, "Move completion requires captured Release storage")
	}
	return &MoveCompletion{ledger: ledger}, nil
}

// PrepareFinish checks the captured graph and joins its serving outcome to the
// final Task transaction. Unresolved retirement or discard retains the hold.
func (owner *MoveCompletion) PrepareFinish(
	ctx context.Context,
	finished workqueue.FinishedWork,
	at time.Time,
) (workqueue.Change, error) {
	task := finished.Task.Task
	if task.Action != workexecution.ActionMove || task.Validate() != nil || !task.PublicationComplete ||
		task.Progress.Unsettled() != 0 || task.FinishedAt != nil || task.CollectionStartedAt != nil ||
		finished.Task.Revision <= 0 || finished.ReadRevision < finished.Task.Revision ||
		at.Before(task.UpdatedAt) ||
		len(finished.Items) != int(task.ExpectedItems) {
		return workqueue.Change{}, errs.New(
			errs.KindStateConflict,
			"Move completion requires its fully settled graph",
		)
	}
	succeeded := task.Progress.Succeeded == task.ExpectedItems
	if !succeeded && task.MoveCutover == nil {
		return owner.ledger.PrepareMoveDiscardFinish(ctx, finished.Task, finished.ReadRevision)
	}
	request, guard, err := owner.ledger.ReadDirectReleaseTaskPreparation(
		ctx,
		finished.Task,
		finished.ReadRevision,
	)
	if err != nil {
		return workqueue.Change{}, err
	}
	actual := make(map[string]workqueue.ItemSnapshot, len(finished.Items))
	for _, snapshot := range finished.Items {
		item := snapshot.Item
		if snapshot.Revision <= 0 || snapshot.Revision > finished.Task.Revision || item.Validate() != nil ||
			item.TaskID != task.ID || item.Phase != workexecution.Settled || item.Result == nil ||
			item.ActiveAttemptID != "" ||
			actual[item.ID].Revision != 0 {
			return workqueue.Change{}, errs.New(
				errs.KindStateConflict,
				"Move graph contains unresolved or foreign work",
			)
		}
		actual[item.ID] = snapshot
	}
	release := actual[request.Configuration.WorkItemID]
	if request.Move == nil || release.Revision == 0 {
		return workqueue.Change{}, errs.New(
			errs.KindStateConflict,
			"Move completion lacks its captured destination Release",
		)
	}
	view := workqueue.View{Task: finished.Task, Item: release, ReadRevision: finished.ReadRevision}
	rollout, found, err := owner.ledger.ReadServiceRollout(ctx, view)
	if err != nil {
		return workqueue.Change{}, err
	}
	if !found {
		return workqueue.Change{}, errs.New(
			errs.KindStateConflict,
			"Move completion has no captured Service rollout",
		)
	}
	defer clear(rollout.Record.CandidateArtifact)
	if err := request.Matches(task, release.Item, rollout.Record); err != nil {
		return workqueue.Change{}, err
	}
	edge, cleanup, err := finishedMoveMembers(task, request, release.Item, actual)
	if err != nil {
		return workqueue.Change{}, err
	}
	var change workqueue.Change
	if succeeded {
		change, err = owner.ledger.PrepareMoveFinish(ctx, view, request, rollout.Record.Render, edge, cleanup)
	} else {
		discard := actual[workexecution.MoveDestinationDiscardWorkID(task)].Item
		if !restoredMoveGraph(task, release.Item, edge, cleanup, discard) {
			return workqueue.Change{}, errs.New(
				errs.KindStateConflict,
				"Move restoration requires the failed edge, waived source retirement and completed destination discard",
			)
		}
		change, err = owner.ledger.PrepareRestoredMoveDiscardFinish(ctx, finished.Task, finished.ReadRevision)
	}
	if err != nil {
		return workqueue.Change{}, err
	}
	change.Conditions = append(change.Conditions, guard,
		keyvalue.Condition{Key: workqueue.TaskKey(task.ID), ModRevision: finished.Task.Revision},
		keyvalue.Condition{
			Key: releaserender.ServiceRolloutKey(
				task.Scope.EnvironmentID,
				task.ID,
				release.Item.ID,
			),
			ModRevision: rollout.Revision,
		},
	)
	return change, nil
}

func restoredMoveGraph(task workexecution.Task, release, edge, cleanup, discard workexecution.Item) bool {
	return task.MoveCutover != nil && task.Stop == nil && task.FirstFailure != nil &&
		task.Progress.Failed == 1 && task.Progress.Cancelled == 1 && task.Progress.Superseded == 0 &&
		release.Outcome == workexecution.Succeeded && edge.Outcome == workexecution.Failed &&
		edge.ID == task.MoveCutover.WorkItemID && edge.FirstFailure != nil &&
		cleanup.Outcome == workexecution.Cancelled && cleanup.AttemptNumber == 0 && cleanup.Input == nil &&
		discard.Outcome == workexecution.Succeeded && discard.AttemptNumber > 0
}

func finishedMoveMembers(
	task workexecution.Task,
	request etcd.DirectReleasePreparation,
	release workexecution.Item,
	actual map[string]workqueue.ItemSnapshot,
) (workexecution.Item, workexecution.Item, error) {
	var edge, cleanup workexecution.Item
	graph, err := request.WorkGraph(task, release)
	if err != nil {
		return edge, cleanup, err
	}
	for _, expected := range graph {
		item := actual[expected.ID].Item
		if item.ID != expected.ID || item.Operation != expected.Operation || item.TargetID != expected.TargetID ||
			item.TargetName != expected.TargetName || item.Placement != expected.Placement ||
			!item.CreatedAt.Equal(expected.CreatedAt) ||
			!slices.Equal(item.Claims, expected.Claims) ||
			!slices.Equal(item.Dependencies, expected.Dependencies) ||
			(expected.Input != nil && (item.Input == nil || *item.Input != *expected.Input)) {
			return edge, cleanup, errs.New(
				errs.KindStateConflict,
				"Move Work differs from its accepted graph",
			)
		}
		switch item.Operation {
		case workexecution.PublicIngress:
			edge = item
		case workexecution.ServiceLifecycle:
			if item.Placement.HostID == request.Move.Reservation.SourceHostID {
				cleanup = item
			}
		}
	}
	return edge, cleanup, nil
}
