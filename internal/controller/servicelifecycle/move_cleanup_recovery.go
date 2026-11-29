package servicelifecycle

import (
	"context"
	"time"

	"github.com/AlanD20/groundplane/internal/common/lifecycleexecution"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/controller/workdispatch"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

func moveCleanupRecoveryKey(workID, failureID string) string {
	return moveCleanupRecoveryPrefix(workID) + failureID
}

func moveCleanupRecoveryPrefix(workID string) string {
	return "/v1/execution/service-move-cleanup/recovery/" + workID + "/"
}

func (owner *MoveCleanup) Admit(ctx context.Context, request workqueue.Assignment, at time.Time,
) (workdispatch.Decision, error) {
	task, item := request.Task.Task, request.Item.Item
	if request.DecisionOnly || !matchesMoveLifecycle(task, item) || !task.PublicationComplete ||
		task.FinishedAt != nil || task.CollectionStartedAt != nil ||
		item.Phase != workexecution.Ready || item.ActiveAttemptID != "" || at.Before(item.UpdatedAt) ||
		request.Executor.Record.Identity.HostID != item.Placement.HostID {
		return workdispatch.Decision{}, moveCleanupConflict(
			"Move cleanup does not own this source assignment",
		)
	}
	view := workqueue.View{
		Task:         request.Task,
		Item:         request.Item,
		ReadRevision: request.ReadRevision,
	}
	procedure, err := owner.loadProcedure(ctx, view)
	if err != nil {
		return workdispatch.Decision{}, err
	}
	deadline := item.Deadline
	switch request.Direction {
	case workexecution.Recovery:
		if !at.Before(deadline) {
			change, err := workqueue.PrepareCleanupRetryExpiry(request.Task, request.Item, at)
			return workdispatch.Decision{
				Disposition: workdispatch.NeedsAttention,
				Change:      change,
			}, err
		}
		_, guard, err := owner.loadRecovery(ctx, view, procedure.input)
		if err != nil {
			return workdispatch.Decision{}, err
		}
		procedure.conditions = append(procedure.conditions, guard)
	case workexecution.Forward:
		if task.Deadline.Before(deadline) {
			deadline = task.Deadline
		}
		if task.Stop != nil && !workexecution.MoveDiscardGranted(task, item) ||
			item.ForwardRevoked ||
			!at.Before(deadline) {
			return workdispatch.Decision{}, moveCleanupConflict(
				"Move cleanup forward assignment is unavailable",
			)
		}
	default:
		return workdispatch.Decision{}, moveCleanupConflict(
			"Move cleanup assignment direction is invalid",
		)
	}
	return workdispatch.Decision{Disposition: workdispatch.Dispatch, Deadline: deadline,
		Change: workqueue.Change{Conditions: procedure.conditions}}, nil
}

func (owner *MoveCleanup) loadRecovery(
	ctx context.Context,
	view workqueue.View,
	input *agentpb.ServiceLifecycleWorkInput,
) (lifecycleexecution.Recovery, keyvalue.Condition, error) {
	task, item := view.Task.Task, view.Item.Item
	if item.Input == nil || item.Result == nil || item.Result.Validate() != nil {
		return lifecycleexecution.Recovery{}, keyvalue.Condition{}, moveCleanupConflict(
			"Move cleanup has no forward failure",
		)
	}
	raw, guard, err := owner.readCleanupEvidence(
		ctx,
		moveCleanupRecoveryKey(item.ID, item.Result.ID),
		view.ReadRevision,
	)
	if err != nil {
		return lifecycleexecution.Recovery{}, keyvalue.Condition{}, err
	}
	defer clear(raw)
	source, err := lifecycleexecution.DecodeRecovery(input, raw)
	if err != nil {
		return lifecycleexecution.Recovery{}, keyvalue.Condition{}, err
	}
	forward := source.Forward
	if source.Evidence != *item.Result || forward.TaskID != task.ID ||
		forward.WorkItemID != item.ID ||
		forward.Input != *item.Input ||
		forward.Number > item.AttemptNumber ||
		forward.Executor.HostID != item.Placement.HostID {
		return lifecycleexecution.Recovery{}, keyvalue.Condition{}, moveCleanupConflict(
			"Move cleanup failure belongs to another execution",
		)
	}
	return source, guard, nil
}

// PrepareWorkRetry queues read-only inspection of an interrupted cleanup stage.
// The completed prefix and the original failure are immutable across retries.
func (owner *MoveCleanup) PrepareWorkRetry(
	ctx context.Context,
	task workqueue.TaskSnapshot,
	item workqueue.ItemSnapshot,
	previous workqueue.AttemptSnapshot,
	revision int64,
	at time.Time,
) (workqueue.Change, error) {
	if !matchesMoveLifecycle(task.Task, item.Item) || task.Task.CollectionStartedAt != nil ||
		item.Item.Phase != workexecution.Attention || previous.Attempt.Result == nil {
		return workqueue.Change{}, moveCleanupConflict(
			"Move cleanup has no interrupted effect to inspect",
		)
	}
	view := workqueue.View{Task: task, Item: item, ReadRevision: revision}
	procedure, err := owner.loadProcedure(ctx, view)
	if err != nil {
		return workqueue.Change{}, err
	}
	source, guard, err := owner.loadRecovery(ctx, view, procedure.input)
	if err != nil {
		return workqueue.Change{}, err
	}
	attempt := previous.Attempt
	if attempt.Direction == workexecution.Recovery {
		if item.Item.CleanupResult == nil || *item.Item.CleanupResult != *attempt.Result ||
			source.ValidateFor(attempt, procedure.input) != nil {
			return workqueue.Change{}, moveCleanupConflict(
				"Move cleanup Retry differs from its saved inspection result",
			)
		}
	} else if !workexecution.SameAssignment(source.Forward, attempt) || source.Evidence != *attempt.Result {
		return workqueue.Change{}, moveCleanupConflict("Move cleanup Retry differs from its saved forward attempt")
	}
	change, err := workqueue.PrepareRetry(task, item, previous, workexecution.RetryDecision{
		Direction: workexecution.Recovery, Result: *attempt.Result, NotBefore: at, Deadline: at.Add(2 * time.Minute),
	}, at)
	if err != nil {
		return workqueue.Change{}, err
	}
	change.Conditions = append(change.Conditions, procedure.conditions...)
	change.Conditions = append(change.Conditions, guard)
	return change, nil
}

func (owner *MoveCleanup) recoveryAssignment(ctx context.Context, view workqueue.ResumeView,
) (*agentpb.ServiceLifecycleAssignment, []keyvalue.Condition, error) {
	task, item, attempt := view.Work.Task.Task, view.Work.Item.Item, view.Attempt.Attempt
	if !view.CurrentExecutor || !view.ActiveAttempt ||
		attempt.Direction != workexecution.Recovery ||
		workexecution.ValidateDelivery(item, attempt) != nil ||
		!task.PublicationComplete ||
		task.FinishedAt != nil ||
		task.CollectionStartedAt != nil {
		return nil, nil, moveCleanupConflict(
			"Move cleanup inspection has no active source assignment",
		)
	}
	procedure, err := owner.loadProcedure(ctx, view.Work)
	if err != nil {
		return nil, nil, err
	}
	source, guard, err := owner.loadRecovery(ctx, view.Work, procedure.input)
	if err != nil {
		return nil, nil, err
	}
	if source.ValidateFor(attempt, procedure.input) != nil {
		return nil, nil, moveCleanupConflict(
			"Move cleanup inspection differs from its captured stage",
		)
	}
	raw, err := lifecycleexecution.EncodeRecovery(procedure.input, source)
	if err != nil {
		return nil, nil, err
	}
	identity, err := workexecution.EncodeAgentAttempt(attempt)
	if err != nil {
		clear(raw)
		return nil, nil, err
	}
	return &agentpb.ServiceLifecycleAssignment{
		Attempt: identity, Input: procedure.input, RecoverySource: raw,
	}, append(procedure.conditions, guard), nil
}
