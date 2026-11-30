package publicingressoperator

import (
	"context"
	"time"

	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	storage "github.com/AlanD20/groundplane/internal/infra/etcd/publicingress"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"github.com/AlanD20/groundplane/pkg/errs"
)

func (work *Work) PrepareFinish(
	_ context.Context, finished workqueue.FinishedWork, _ time.Time,
) (workqueue.Change, error) {
	if finished.Task.Task.Action != TaskAction || finished.Task.Task.ExpectedItems != 1 ||
		len(finished.Items) != 1 {
		return workqueue.Change{}, conflict("public ingress Task has an unexpected work graph")
	}
	item := finished.Items[0]
	if !matchesHost(finished.Task.Task, item.Item) || item.Item.Phase != workexecution.Settled ||
		item.Item.Result == nil || item.Item.ActiveAttemptID != "" {
		return workqueue.Change{}, conflict("public ingress Task has unresolved work")
	}
	// The operation's durable publication or restoration was committed with
	// the terminal attempt. An unstarted failure cleared its pending owner
	// in the same transaction as settlement.
	return workqueue.Change{Conditions: []keyvalue.Condition{
		{Key: workqueue.ItemKey(item.Item.ID), ModRevision: item.Revision},
	}}, nil
}

func (work *Work) PrepareWorkRetry(
	ctx context.Context, task workqueue.TaskSnapshot, item workqueue.ItemSnapshot,
	previous workqueue.AttemptSnapshot, revision int64, at time.Time,
) (workqueue.Change, error) {
	if workexecution.IsGitRefreshPrune(task.Task, item.Item) {
		view := workqueue.View{Task: task, Item: item, ReadRevision: revision}
		return work.retryGitPrune(ctx, view, previous, at)
	}
	if !matchesHost(task.Task, item.Item) || task.Task.CollectionStartedAt != nil ||
		item.Item.Phase != workexecution.Attention || previous.Attempt.Result == nil || previous.Attempt.FinishedAt == nil ||
		previous.Attempt.Number != item.Item.AttemptNumber ||
		previous.Attempt.TaskID != task.Task.ID || previous.Attempt.WorkItemID != item.Item.ID {
		return workqueue.Change{}, errs.New(
			errs.KindTaskNotRetryable,
			"public ingress can retry only its exact pending recovery",
		)
	}
	state, _, err := work.capturedAt(
		ctx,
		workqueue.View{Task: task, Item: item, ReadRevision: revision},
	)
	if err != nil {
		return workqueue.Change{}, err
	}
	if !state.Pending.Authorized {
		return workqueue.Change{}, errs.New(
			errs.KindTaskNotRetryable,
			"public ingress recovery has no prior authorized effect",
		)
	}
	change, err := workqueue.PrepareRetry(task, item, previous, workexecution.RetryDecision{
		Direction: workexecution.Recovery, Result: *previous.Attempt.Result, NotBefore: at,
		Deadline: at.Add(activationTimeout),
	}, at)
	if err != nil {
		return workqueue.Change{}, err
	}
	change.Conditions = append(change.Conditions, stateGuard(state).Conditions...)
	return change, nil
}

func (work *Work) RetireWork(
	ctx context.Context, view workqueue.View, _ time.Time, final bool,
) (bool, workqueue.Change, error) {
	task, item := view.Task.Task, view.Item.Item
	if workexecution.IsGitRefreshPrune(task, item) {
		return work.retireGitPrune(ctx, view, final)
	}
	unmaterialized := (matchesMoveEdge(task, item) || matchesGitRefreshEdge(task, item)) &&
		item.Input == nil &&
		item.Phase == workexecution.Settled &&
		item.Result != nil
	if (!matchesHost(task, item) && !unmaterialized) || task.CollectionStartedAt == nil {
		return false, workqueue.Change{}, conflict("public ingress work has no collection fence")
	}
	state, err := work.operator.ingress.Read(ctx, view.Item.Item.TargetID)
	if err != nil {
		return false, workqueue.Change{}, err
	}
	if state.Pending != nil && state.Pending.TaskID == view.Task.Task.ID {
		return false, workqueue.Change{}, nil
	}
	if state.Move != nil && state.Move.TaskID == task.ID {
		return false, workqueue.Change{}, nil
	}
	if state.GitRefresh != nil && state.GitRefresh.TaskID == task.ID {
		return false, workqueue.Change{}, nil
	}
	change := stateGuard(state)
	if final && task.Action == workexecution.ActionMove {
		change.Mutations = append(change.Mutations, keyvalue.Mutation{
			Type: keyvalue.MutationDelete, Key: storage.MoveRestorationKey(task.ID),
		}, keyvalue.Mutation{Type: keyvalue.MutationDelete, Key: storage.MoveReverseDrainKey(task.ID)})
	}
	return true, change, nil
}

func (work *Work) PrepareAttemptRetirement(
	view workqueue.View, attempt workqueue.AttemptSnapshot,
) (workqueue.Change, error) {
	if !matchesHost(view.Task.Task, view.Item.Item) || view.Task.Task.CollectionStartedAt == nil ||
		attempt.Attempt.TaskID != view.Task.Task.ID || attempt.Attempt.WorkItemID != view.Item.Item.ID ||
		attempt.Attempt.FinishedAt == nil {
		return workqueue.Change{}, conflict("public ingress attempt has no collection fence")
	}
	// The replay proof is sealed in the attempt reference; there is no
	// independent attempt payload to collect.
	return workqueue.Change{}, nil
}
