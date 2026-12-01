package repositorybuild

import (
	"context"
	"time"

	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"github.com/AlanD20/groundplane/pkg/errs"
)

func (service *Service) Settle(
	ctx context.Context,
	queue *workqueue.Repository,
	delivery workqueue.Delivery,
	at time.Time,
) error {
	attempt := delivery.Attempt.Attempt
	view, err := queue.ReadResume(ctx, attempt.TaskID, attempt.WorkItemID, attempt.ID, attempt.Executor)
	if err != nil || view.Attempt.Attempt.FinishedAt != nil {
		return err
	}
	var completion workqueue.Completion
	if view.CurrentExecutor {
		completion, err = queue.ReadCompletionAt(ctx, view)
	} else {
		completion, err = queue.ReadInterruptedRepositoryBuildAt(ctx, view)
	}
	if err != nil {
		return err
	}
	_, capture, err := service.loadCapture(ctx, view.Work.Item.Item, view.Work.ReadRevision)
	if err != nil {
		return err
	}
	outcome, resultGuard, err := service.loadResult(ctx, attempt, view.Work.ReadRevision)
	if err != nil {
		return err
	}
	if !outcome.matches(attempt) {
		return errs.New(errs.KindStateConflict, "repository Build has no saved attempt result")
	}
	evidence, err := resultReference(attempt.Input, outcome)
	if err != nil {
		return err
	}
	state := workexecution.Failed
	if outcome.ImageDigest != "" {
		state = workexecution.Succeeded
	}
	if outcome.Cleaned && attempt.Direction == workexecution.Forward {
		if stop := view.Work.Task.Task.Stop; stop != nil {
			state = stop.Outcome
		} else if view.Work.Item.Item.ForwardRevoked {
			state = workexecution.Superseded
		}
	}
	completion.At = at
	completion.Result = workexecution.Completion{Outcome: state, Evidence: evidence, EffectsSettled: outcome.Cleaned}
	var change workqueue.Change
	if !outcome.Cleaned && attempt.Direction == workexecution.Forward {
		change, err = workqueue.PrepareCompletionWithRecovery(completion, at.Add(2*time.Minute))
	} else {
		change, err = workqueue.PrepareCompletion(completion)
	}
	if err != nil {
		return err
	}
	change.Conditions = append(change.Conditions, capture, resultGuard)
	committed, err := queue.Commit(ctx, change)
	if err != nil {
		return err
	}
	if !committed.Succeeded {
		return errs.New(errs.KindExecutionWriteContention, "repository Build changed before settlement")
	}
	return nil
}

func (service *Service) PrepareFinish(
	ctx context.Context,
	finished workqueue.FinishedWork,
	_ time.Time,
) (workqueue.Change, error) {
	if finished.Task.Task.Action != workexecution.ActionBuild || len(finished.Items) != 1 {
		return workqueue.Change{}, errs.New(errs.KindStateConflict, "repository Build requires a single captured input")
	}
	item := finished.Items[0].Item
	_, capture, err := service.loadCapture(ctx, item, finished.ReadRevision)
	if err != nil {
		return workqueue.Change{}, err
	}
	if item.AttemptNumber == 0 {
		if item.Result == nil || *item.Result != *item.Input || item.Outcome == workexecution.Succeeded {
			return workqueue.Change{}, errs.New(
				errs.KindStateConflict,
				"unstarted repository Build cannot publish an image",
			)
		}
		return workqueue.Change{Conditions: []keyvalue.Condition{capture}}, nil
	}
	_, attempt, err := service.queue.ReadAttempt(ctx, item.TaskID, item.ID, item.AttemptNumber, finished.ReadRevision)
	if err != nil {
		return workqueue.Change{}, err
	}
	outcome, proof, err := service.loadResult(ctx, attempt.Attempt, finished.ReadRevision)
	if err != nil {
		return workqueue.Change{}, err
	}
	evidence, err := resultReference(attempt.Attempt.Input, outcome)
	if err != nil {
		return workqueue.Change{}, err
	}
	settled := item.Result
	if attempt.Attempt.Direction == workexecution.Recovery {
		settled = item.CleanupResult
	}
	if !outcome.matches(attempt.Attempt) || !outcome.Cleaned || settled == nil || *settled != evidence ||
		attempt.Attempt.FinishedAt == nil || attempt.Attempt.Result == nil || *attempt.Attempt.Result != evidence {
		return workqueue.Change{}, errs.New(
			errs.KindStateConflict,
			"repository Build still has unresolved build resources",
		)
	}
	return workqueue.Change{Conditions: []keyvalue.Condition{capture, proof}}, nil
}

func (service *Service) PrepareWorkRetry(ctx context.Context, task workqueue.TaskSnapshot, item workqueue.ItemSnapshot,
	previous workqueue.AttemptSnapshot, revision int64, at time.Time,
) (workqueue.Change, error) {
	if item.Item.Phase != workexecution.Attention || previous.Attempt.Result == nil {
		return workqueue.Change{}, errs.New(
			errs.KindTaskNotRetryable,
			"repository Build Retry is available only for captured cleanup",
		)
	}
	_, capture, err := service.loadCapture(ctx, item.Item, revision)
	if err != nil {
		return workqueue.Change{}, err
	}
	change, err := workqueue.PrepareRetry(task, item, previous, workexecution.RetryDecision{
		Direction: workexecution.Recovery, Result: *previous.Attempt.Result, NotBefore: at, Deadline: at.Add(2 * time.Minute),
	}, at)
	change.Conditions = append(change.Conditions, capture)
	return change, err
}
