package workdispatch

import (
	"context"
	"time"

	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

func renewCompensationWindow(
	ctx context.Context,
	queue *workqueue.Repository,
	view workqueue.View,
	at time.Time,
) (bool, error) {
	prepare := queue.PrepareMoveRetirementWindow
	if workexecution.IsMoveDiscard(view.Task.Task, view.Item.Item) {
		prepare = queue.PrepareMoveDiscardWindow
	}
	if workexecution.IsGitReleaseRestoration(view.Task.Task, view.Item.Item) {
		prepare = queue.PrepareGitReleaseRestorationWindow
	}
	if workexecution.IsGitRefreshPrune(view.Task.Task, view.Item.Item) {
		prepare = queue.PrepareGitRefreshPruneWindow
	}
	change, err := prepare(ctx, view, at)
	if err != nil || len(change.Mutations) == 0 {
		return false, err
	}
	defer keyvalue.ClearMutationValues(change.Mutations)
	result, err := queue.Commit(ctx, change)
	keyvalue.ClearValues(result.FailureReads)
	return result.Succeeded, err
}
