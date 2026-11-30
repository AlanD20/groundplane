package publicingressoperator

import (
	"context"
	"time"

	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"github.com/AlanD20/groundplane/pkg/errs"
)

func (work *Work) retryGitPrune(
	ctx context.Context,
	view workqueue.View,
	previous workqueue.AttemptSnapshot,
	at time.Time,
) (workqueue.Change, error) {
	task, item, attempt := view.Task.Task, view.Item.Item, previous.Attempt
	closed := task.CollectionStartedAt != nil || item.ActiveAttemptID != ""
	saved := attempt.FinishedAt != nil && attempt.Result != nil && attempt.Outcome == workexecution.Failed
	current := previous.Revision > 0 && previous.Revision <= view.ReadRevision &&
		attempt.Number == item.AttemptNumber &&
		attempt.TaskID == task.ID &&
		attempt.WorkItemID == item.ID
	if closed || !saved || !current {
		return workqueue.Change{}, errs.New(
			errs.KindTaskNotRetryable,
			"Git edge prune has no exact failed cleanup to resume",
		)
	}
	captured, err := work.captureGitPrune(ctx, view)
	if err != nil {
		return workqueue.Change{}, err
	}
	if _, err := matchesGitPruneRetryResult(item, attempt, captured.plan); err != nil {
		return workqueue.Change{}, err
	}
	direction := workexecution.Recovery
	if attempt.Direction == workexecution.Forward && attempt.StartedAt == nil {
		direction = workexecution.Forward
	}
	decision := workexecution.RetryDecision{Direction: direction, Result: *attempt.Result,
		NotBefore: at, Deadline: at.Add(activationTimeout)}
	change, err := work.prepareGitPruneRetry(ctx, view, previous, decision, at)
	if err != nil {
		return workqueue.Change{}, err
	}
	change.Conditions = append(change.Conditions, captured.guards...)
	return change, nil
}

func (work *Work) prepareGitPruneRetry(ctx context.Context, view workqueue.View, previous workqueue.AttemptSnapshot,
	decision workexecution.RetryDecision, at time.Time,
) (workqueue.Change, error) {
	if decision.Direction == workexecution.Forward {
		_, guard, err := work.gitPrune.readGitPruneStart(ctx, view)
		if err != nil {
			return workqueue.Change{}, err
		}
		if guard.ModRevision != 0 {
			return workqueue.Change{}, conflict("Git edge prune cannot repeat a Forward Start")
		}
		change, err := work.queue.PrepareUnstartedGitPruneRetry(ctx, view, previous, decision, at)
		if err != nil {
			return workqueue.Change{}, err
		}
		change.Conditions = append(change.Conditions, guard)
		return change, nil
	}
	guards, _, err := work.gitPrune.authorizeGitPruneDirection(ctx, view, decision.Direction)
	if err != nil {
		return workqueue.Change{}, err
	}
	change, err := workqueue.PrepareRetry(view.Task, view.Item, previous, decision, at)
	if err != nil {
		return workqueue.Change{}, err
	}
	change.Conditions = append(change.Conditions, guards...)
	return change, nil
}

func (work *Work) retireGitPrune(ctx context.Context, view workqueue.View, final bool) (
	bool, workqueue.Change, error,
) {
	task, item := view.Task.Task, view.Item.Item
	if work.gitPrune == nil || task.CollectionStartedAt == nil || task.FinishedAt == nil ||
		item.Phase != workexecution.Settled || item.ActiveAttemptID != "" || item.Result == nil {
		return false, workqueue.Change{}, conflict("Git edge prune Work has no collection fence")
	}
	state, err := work.gitPrune.edge.ReadAt(ctx, item.TargetID, view.ReadRevision)
	if err != nil {
		return false, workqueue.Change{}, err
	}
	if state.GitRefresh != nil && state.GitRefresh.TaskID == task.ID {
		return false, workqueue.Change{}, nil
	}
	change := stateGuard(state)
	if item.Input == nil {
		return true, change, nil
	}
	_, plan, err := work.gitPrune.readGitPrunePlanRecord(ctx, view)
	if err != nil {
		return false, workqueue.Change{}, err
	}
	_, start, err := work.gitPrune.readGitPruneStart(ctx, view)
	if err != nil {
		return false, workqueue.Change{}, err
	}
	change.Conditions = append(change.Conditions, plan, start)
	if final {
		change.Mutations = append(
			change.Mutations,
			keyvalue.Mutation{Type: keyvalue.MutationDelete, Key: plan.Key},
		)
		if start.ModRevision > 0 {
			change.Mutations = append(
				change.Mutations,
				keyvalue.Mutation{Type: keyvalue.MutationDelete, Key: start.Key},
			)
		}
	}
	return true, change, nil
}
