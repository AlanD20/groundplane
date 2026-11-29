package privateorigin

import (
	"context"
	"time"

	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	storage "github.com/AlanD20/groundplane/internal/infra/etcd/privateorigin"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"github.com/AlanD20/groundplane/pkg/errs"
)

func (work *Work) Stop(ctx context.Context, task workqueue.TaskSnapshot, item workqueue.ItemSnapshot,
	at time.Time,
) (workqueue.Change, error) {
	unmaterialized := serviceOriginAction(task.Task.Action) && item.Item.Input == nil &&
		matchesOriginItem(task.Task, item.Item)
	if task.Task.Stop == nil || !unmaterialized && !matches(task.Task, item.Item) {
		return workqueue.Change{}, conflict("private origin work has no matching stop request")
	}
	if !unmaterialized && (item.Item.AttemptNumber != 0 || item.Item.ActiveAttemptID != "") {
		return workqueue.PrepareRevocation(task, item, task.Task.Stop.Outcome, at)
	}
	view, err := work.queue.ReadWork(ctx, task.Task.ID, item.Item.ID, 0)
	if err != nil {
		return workqueue.Change{}, err
	}
	if view.Task.Revision != task.Revision || view.Item.Revision != item.Revision {
		return workqueue.Change{}, conflict("private origin work changed before stopping")
	}
	if unmaterialized {
		return work.stopWaiting(ctx, view, at)
	}
	capture, err := work.captured(ctx, view)
	if err != nil {
		return workqueue.Change{}, err
	}
	return work.cancelUnstarted(view, capture, at)
}

func (work *Work) stopWaiting(ctx context.Context, view workqueue.View, at time.Time) (workqueue.Change, error) {
	guards, err := work.unmaterializedGuards(ctx, view)
	if err != nil {
		return workqueue.Change{}, err
	}
	settled, err := workqueue.PrepareInputSettlement(view, at)
	if err != nil {
		return workqueue.Change{}, err
	}
	joined, err := workqueue.JoinChanges(guards, settled)
	if err != nil {
		keyvalue.ClearMutationValues(settled.Mutations)
	}
	return joined, err
}

func (work *Work) unmaterializedGuards(ctx context.Context, view workqueue.View) (workqueue.Change, error) {
	task, item := view.Task.Task, view.Item.Item
	if !serviceOriginAction(task.Action) || item.Input != nil || item.AttemptNumber != 0 ||
		item.ActiveAttemptID != "" || !matchesOriginItem(task, item) {
		return workqueue.Change{}, conflict("private origin Work has executable or retained assignment authority")
	}
	plan, err := storage.ReadWorkPlan(ctx, work.reader, item.ID, view.ReadRevision)
	if err != nil {
		return workqueue.Change{}, err
	}
	state, err := storage.ReadState(ctx, work.reader, item.TargetID, view.ReadRevision)
	if err != nil {
		return workqueue.Change{}, err
	}
	if plan.Revision != 0 || state.Record.OwnsPending(task.ID, item.ID) {
		return workqueue.Change{}, conflict("private origin Work still owns a saved plan or reservation")
	}
	guards := storage.StateGuard(state)
	guards.Conditions = append(guards.Conditions, keyvalue.Condition{Key: storage.WorkPlanKey(item.ID)})
	return guards, nil
}

func (work *Work) cancelUnstarted(view workqueue.View, capture capturedWork, at time.Time) (workqueue.Change, error) {
	task, item := view.Task.Task, view.Item.Item
	change, err := workqueue.PrepareUnstartedSettlement(view.Task, view.Item, workexecution.Completion{
		Outcome: failureOutcome(task, item), Evidence: *item.Input, EffectsSettled: true,
	}, at)
	if err != nil {
		return workqueue.Change{}, err
	}
	cancel, err := storage.PrepareCancel(capture.plan, capture.state)
	if err != nil {
		keyvalue.ClearMutationValues(change.Mutations)
		return workqueue.Change{}, err
	}
	joined, err := workqueue.JoinChanges(change, cancel)
	if err != nil {
		keyvalue.ClearMutationValues(change.Mutations)
		keyvalue.ClearMutationValues(cancel.Mutations)
	}
	return joined, err
}

func (work *Work) PrepareWorkRetry(ctx context.Context, task workqueue.TaskSnapshot, item workqueue.ItemSnapshot,
	previous workqueue.AttemptSnapshot, revision int64, at time.Time,
) (workqueue.Change, error) {
	if !matches(task.Task, item.Item) || task.Task.CollectionStartedAt != nil ||
		item.Item.Phase != workexecution.Attention || previous.Attempt.Result == nil || previous.Attempt.FinishedAt == nil ||
		previous.Attempt.Number != item.Item.AttemptNumber || previous.Attempt.TaskID != task.Task.ID ||
		previous.Attempt.WorkItemID != item.Item.ID {
		return workqueue.Change{}, errs.New(
			errs.KindTaskNotRetryable,
			"private origin Retry requires settled attempt evidence and pending recovery",
		)
	}
	capture, err := work.captured(ctx, workqueue.View{Task: task, Item: item, ReadRevision: revision})
	if err != nil {
		return workqueue.Change{}, err
	}
	if !capture.state.Record.Authorized {
		return workqueue.Change{}, errs.New(
			errs.KindTaskNotRetryable,
			"private origin recovery has no previously granted effect",
		)
	}
	change, err := workqueue.PrepareRetry(task, item, previous, workexecution.RetryDecision{
		Direction: workexecution.Recovery, Result: *previous.Attempt.Result, NotBefore: at,
		Deadline: at.Add(recoveryTimeout),
	}, at)
	if err != nil {
		return workqueue.Change{}, err
	}
	change.Conditions = append(change.Conditions, capture.guard().Conditions...)
	return change, nil
}

func (work *Work) PrepareFinish(ctx context.Context, finished workqueue.FinishedWork, _ time.Time,
) (workqueue.Change, error) {
	task := finished.Task.Task
	if task.Action != workexecution.ActionApply || len(finished.Items) != 1 {
		return workqueue.Change{}, conflict("private origin Task has an unexpected work graph")
	}
	item := finished.Items[0]
	if !matches(task, item.Item) || item.Item.Phase != workexecution.Settled ||
		item.Item.ActiveAttemptID != "" || item.Item.Result == nil {
		return workqueue.Change{}, conflict("private origin Task still owns unresolved work")
	}
	state, err := storage.ReadState(ctx, work.reader, task.TargetID, finished.ReadRevision)
	if err != nil {
		return workqueue.Change{}, err
	}
	if state.Record.OwnsPending(task.ID, "") {
		return workqueue.Change{}, conflict("private origin Task still owns a pending publication")
	}
	change := storage.StateGuard(state)
	change.Conditions = append(
		change.Conditions,
		keyvalue.Condition{Key: workqueue.ItemKey(item.Item.ID), ModRevision: item.Revision},
	)
	return change, nil
}

func (work *Work) RetireWork(ctx context.Context, view workqueue.View, _ time.Time, final bool,
) (bool, workqueue.Change, error) {
	task, item := view.Task.Task, view.Item.Item
	if task.CollectionStartedAt == nil {
		return false, workqueue.Change{}, conflict("private origin work has no collection fence")
	}
	if serviceOriginAction(task.Action) && item.Input == nil && item.Phase == workexecution.Settled &&
		item.Result != nil {
		guards, err := work.unmaterializedGuards(ctx, view)
		return err == nil, guards, err
	}
	if !matches(task, item) {
		return false, workqueue.Change{}, conflict("private origin work has no collection fence")
	}
	workID := ""
	if serviceOriginAction(task.Action) {
		workID = item.ID
	}
	state, err := storage.ReadState(ctx, work.reader, item.TargetID, view.ReadRevision)
	if err != nil || state.Record.OwnsPending(task.ID, workID) {
		return false, workqueue.Change{}, err
	}
	change := storage.StateGuard(state)
	if !final {
		return true, change, nil
	}
	plan, err := work.readPlan(ctx, task, item, view.ReadRevision)
	if err != nil || plan.Revision == 0 {
		return err == nil, change, err
	}
	if plan.Record.Capture.TaskID != task.ID || plan.Record.Capture.HostID != item.TargetID ||
		plan.Record.Capture.EnvironmentID != task.Scope.EnvironmentID {
		return false, workqueue.Change{}, conflict("private origin plan belongs to different collected work")
	}
	planGuard := storage.PlanGuard(plan)
	change.Conditions = append(change.Conditions, planGuard.Conditions...)
	key := storage.PlanKey(task.ID)
	if workID != "" {
		key = storage.WorkPlanKey(workID)
	}
	change.Mutations = []keyvalue.Mutation{{Type: keyvalue.MutationDelete, Key: key}}
	return true, change, nil
}

func (work *Work) PrepareAttemptRetirement(view workqueue.View, attempt workqueue.AttemptSnapshot,
) (workqueue.Change, error) {
	if !matches(view.Task.Task, view.Item.Item) || view.Task.Task.CollectionStartedAt == nil ||
		attempt.Attempt.TaskID != view.Task.Task.ID || attempt.Attempt.WorkItemID != view.Item.Item.ID ||
		attempt.Attempt.FinishedAt == nil {
		return workqueue.Change{}, conflict("private origin attempt has no collection fence")
	}
	return workqueue.Change{}, nil
}
