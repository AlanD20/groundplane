package gitreleaserestoration

import (
	"context"
	"time"

	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"github.com/AlanD20/groundplane/pkg/errs"
)

// PrepareWorkRetry resumes only the same native compensation whose previous
// failed attempt is still recorded. The successful Deploy is never retried.
func (service *Service) PrepareWorkRetry(ctx context.Context, task workqueue.TaskSnapshot, item workqueue.ItemSnapshot,
	previous workqueue.AttemptSnapshot, revision int64, at time.Time,
) (workqueue.Change, error) {
	if item.Item.Phase != workexecution.Attention || item.Item.ActiveAttemptID != "" ||
		(item.Item.Cleanup != workexecution.CleanupRequired && item.Item.Cleanup != workexecution.CleanupStopped) ||
		previous.Attempt.Number != item.Item.AttemptNumber || previous.Attempt.Result == nil || previous.Attempt.FinishedAt == nil {
		return workqueue.Change{}, errs.New(
			errs.KindTaskNotRetryable,
			"Git restoration has no saved compensation failure to resume",
		)
	}
	view := workqueue.View{Task: task, Item: item, ReadRevision: revision}
	failed, err := service.loadRetryAuthority(ctx, view, previous.Attempt.Number)
	if err != nil {
		return workqueue.Change{}, err
	}
	if failed.Attempt.Revision != previous.Revision ||
		!workexecution.SameAssignment(failed.Attempt.Attempt, previous.Attempt) ||
		*failed.Attempt.Attempt.Result != *previous.Attempt.Result {
		return workqueue.Change{}, conflict("Git restoration Retry selected a different failure receipt")
	}
	change, err := workqueue.PrepareRetry(task, item, previous, workexecution.RetryDecision{
		Direction: workexecution.Recovery, Result: *previous.Attempt.Result, NotBefore: at,
		Deadline: at.Add(2 * time.Minute),
	}, at)
	if err != nil {
		return workqueue.Change{}, err
	}
	change.Conditions = append(change.Conditions, failed.Conditions...)
	return change, nil
}

// LoadRetryAuthority returns conditions for dispatch to compare with the
// assignment, including the previous typed failure and the currently held edge.
func (service *Service) LoadRetryAuthority(
	ctx context.Context,
	view workqueue.View,
	number uint64,
) ([]keyvalue.Condition, error) {
	failed, err := service.loadRetryAuthority(ctx, view, number)
	return failed.Conditions, err
}

func (service *Service) loadRetryAuthority(
	ctx context.Context,
	view workqueue.View,
	number uint64,
) (etcd.GitRestorationFailureSource, error) {
	var empty etcd.GitRestorationFailureSource
	item := view.Item.Item
	if number == 0 || number != item.AttemptNumber || item.ActiveAttemptID != "" ||
		(item.Cleanup != workexecution.CleanupRequired && item.Cleanup != workexecution.CleanupStopped) {
		return empty, conflict("Git restoration requires the last stopped compensation attempt")
	}
	sources, err := service.readSources(ctx, view)
	if err != nil {
		return empty, err
	}
	defer sources.Clear()
	authority, err := etcd.GitReleaseRestorationAuthority(view.Task.Task, sources)
	if err != nil {
		return empty, err
	}
	guard, err := service.ledger.GitReleaseRestorationInputCondition(ctx, view, sources)
	if err != nil {
		return empty, err
	}
	failed, err := service.ledger.LoadGitReleaseRestorationFailure(
		ctx,
		view,
		number,
		sources.Source.Attempt,
		*authority,
	)
	if err != nil {
		return empty, err
	}
	result := item.Result
	if failed.Attempt.Attempt.Direction == workexecution.Recovery {
		result = item.CleanupResult
	}
	if result == nil || *result != *failed.Attempt.Attempt.Result {
		return empty, conflict("Git restoration Work differs from its exact failed compensation receipt")
	}
	failed.Conditions = append(failed.Conditions, sources.Conditions...)
	failed.Conditions = append(failed.Conditions, guard)
	return failed, nil
}
