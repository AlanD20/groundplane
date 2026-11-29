package workqueue

import (
	"context"
	"time"

	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
)

const moveCompensationWindow = 2 * time.Minute

// PrepareMoveRetirementWindow keeps the post-cutover source retirement pending
// after its ordinary deadline. It only renews idle forward work following the
// exact successful edge Work, under the Move's Environment reservation. Work
// admission still owns execution permission and deadline for each attempt.
func (repository *Repository) PrepareMoveRetirementWindow(
	ctx context.Context,
	view View,
	at time.Time,
) (Change, error) {
	task, item := view.Task.Task, view.Item.Item
	if !workexecution.IsMoveRetirement(task, item) || !task.PublicationComplete || task.Stop != nil ||
		task.FinishedAt != nil || task.CollectionStartedAt != nil || item.ActiveAttemptID != "" ||
		item.ForwardRevoked || item.Cleanup != workexecution.CleanupNone ||
		!waitingInput(item) && item.Phase != workexecution.Ready ||
		view.Task.Revision <= 0 || view.Item.Revision <= 0 ||
		view.ReadRevision < max(view.Task.Revision, view.Item.Revision) ||
		at.IsZero() || at.Location() != time.UTC || at.Before(task.UpdatedAt) || at.Before(item.UpdatedAt) ||
		at.Before(task.Deadline) && at.Before(item.Deadline) {
		return Change{}, invalid("retirement deadline renewal requires expired, protected source Work")
	}
	if task.Progress.Assigned != 0 || task.Progress.Running != 0 {
		return Change{}, nil
	}
	grant := task.MoveCutover
	edge, err := repository.ReadWork(ctx, task.ID, grant.WorkItemID, view.ReadRevision)
	if err != nil {
		return Change{}, err
	}
	cutover := edge.Item.Item
	if cutover.Operation != workexecution.PublicIngress || cutover.Placement.Executor != workexecution.Agent ||
		cutover.Placement.HostID != grant.EdgeHostID || cutover.TargetID != grant.EdgeHostID ||
		cutover.Input == nil || *cutover.Input != grant.Input {
		return Change{}, invalid("retirement deadline renewal requires its captured edge Work")
	}
	if cutover.Phase != workexecution.Settled || cutover.Outcome != workexecution.Succeeded || cutover.Result == nil {
		return Change{}, nil
	}
	return repository.prepareMoveWindow(ctx, view, at,
		keyvalue.Condition{Key: ItemKey(cutover.ID), ModRevision: edge.Item.Revision})
}

// MayRenewMoveDiscard selects exact discard Work that already has a
// compensation reason. A post-grant discard obtains input only from the
// policy owner that has confirmed restoration and reverse drain.
func MayRenewMoveDiscard(task workexecution.Task, item workexecution.Item) bool {
	return workexecution.MoveDiscardGranted(task, item) ||
		workexecution.IsMoveDiscard(task, item) && task.MoveCutover != nil && item.Input != nil
}

// PrepareMoveDiscardWindow renews only idle destination compensation and
// compares the Environment reservation. Admission and Start still require
// the operation owner's captured evidence.
func (repository *Repository) PrepareMoveDiscardWindow(ctx context.Context, view View, at time.Time) (Change, error) {
	task, item := view.Task.Task, view.Item.Item
	if !MayRenewMoveDiscard(task, item) || !task.PublicationComplete ||
		task.FinishedAt != nil || task.CollectionStartedAt != nil || item.ActiveAttemptID != "" ||
		item.ForwardRevoked || item.Cleanup != workexecution.CleanupNone ||
		!waitingInput(item) && !retryWaiting(item) && item.Phase != workexecution.Ready ||
		view.Task.Revision <= 0 || view.Item.Revision <= 0 ||
		view.ReadRevision < max(view.Task.Revision, view.Item.Revision) ||
		at.IsZero() || at.Location() != time.UTC || at.Before(task.UpdatedAt) || at.Before(item.UpdatedAt) ||
		at.Before(task.Deadline) && at.Before(item.Deadline) {
		return Change{}, invalid(
			"discard deadline renewal requires expired, protected destination Work",
		)
	}
	if task.Progress.Assigned != 0 || task.Progress.Running != 0 {
		return Change{}, nil
	}
	return repository.prepareMoveWindow(ctx, view, at)
}

func (repository *Repository) prepareMoveWindow(
	ctx context.Context,
	view View,
	at time.Time,
	conditions ...keyvalue.Condition,
) (Change, error) {
	task, item := view.Task.Task, view.Item.Item
	reservation, err := repository.RequireEnvironmentReservation(ctx, task, view.ReadRevision)
	if err != nil {
		return Change{}, err
	}
	item.Deadline, item.UpdatedAt = at.Add(moveCompensationWindow), at
	if item.Deadline.After(task.Deadline) {
		task.Deadline = item.Deadline
	}
	task.UpdatedAt = at
	change, err := taskChange(view.Task, task)
	if err != nil {
		return Change{}, err
	}
	value, err := EncodeItem(item)
	if err != nil {
		keyvalue.ClearMutationValues(change.Mutations)
		return Change{}, err
	}
	change.Conditions = append(change.Conditions, reservation,
		keyvalue.Condition{Key: ItemKey(item.ID), ModRevision: view.Item.Revision})
	change.Conditions = append(change.Conditions, conditions...)
	change.Mutations = append(change.Mutations,
		keyvalue.Mutation{Type: keyvalue.MutationPut, Key: ItemKey(item.ID), Value: value},
	)
	return change, nil
}
