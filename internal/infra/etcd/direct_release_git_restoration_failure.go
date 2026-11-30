package etcd

import (
	"context"

	"github.com/AlanD20/groundplane/internal/common/releaseexecution"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/releasework"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

// GitRestorationFailureSource is the exact previous native failure, read with
// the current Work and the earlier successful Release and restored ingress.
type GitRestorationFailureSource struct {
	Interruption releaseexecution.RestorationInterruption
	Attempt      workqueue.AttemptSnapshot
	Conditions   []keyvalue.Condition
}

func (ledger *ReleaseLedger) LoadGitReleaseRestorationFailure(
	ctx context.Context,
	view workqueue.View,
	number uint64,
	source workexecution.Attempt,
	authority releaseexecution.GitRestorationAuthority,
) (GitRestorationFailureSource, error) {
	var empty GitRestorationFailureSource
	task, item := view.Task.Task, view.Item.Item
	if ledger == nil || ledger.store == nil || !workexecution.IsGitReleaseRestoration(task, item) ||
		item.Input == nil || number == 0 || number > item.AttemptNumber || view.Task.Revision <= 0 ||
		view.Item.Revision <= 0 || view.ReadRevision < max(view.Task.Revision, view.Item.Revision) {
		return empty, invalidGitReleaseRestoration("Git restoration Retry requires its exact failed Work revision")
	}
	queue, err := workqueue.NewRepository(ledger.store)
	if err != nil {
		return empty, err
	}
	readView, previous, err := queue.ReadAttempt(ctx, task.ID, item.ID, number, view.ReadRevision)
	if err != nil {
		return empty, err
	}
	attempt := previous.Attempt
	if readView.ReadRevision != view.ReadRevision || readView.Task.Revision != view.Task.Revision ||
		readView.Item.Revision != view.Item.Revision || attempt.TaskID != task.ID || attempt.WorkItemID != item.ID ||
		attempt.Input != *item.Input || attempt.Result == nil || attempt.Executor.HostID != item.Placement.HostID ||
		previous.Revision <= 0 || previous.Revision > view.ReadRevision {
		return empty, invalidGitReleaseRestoration("Git restoration Retry differs from its saved failed attempt")
	}
	key := releasework.FailureKey(attempt.Result.ID)
	read, err := ledger.store.GetMany(ctx, keyvalue.GetManyRequest{Keys: []string{key}, Revision: view.ReadRevision})
	if err != nil {
		return empty, err
	}
	if read == nil || read.ReadRevision != view.ReadRevision || len(read.Values) != 1 || read.Values[0] == nil {
		return empty, invalidGitReleaseRestoration("Git restoration Retry has no exact failure receipt")
	}
	defer keyvalue.ClearValues(read.Values)
	value := read.Values[0]
	if value.Key != key || value.ModRevision != previous.Revision {
		return empty, invalidGitReleaseRestoration("Git restoration failure and attempt were not settled together")
	}
	failure, err := releaseexecution.DecodeFailure(attempt, value.Value, *attempt.Result)
	if err != nil {
		return empty, err
	}
	interruption := releaseexecution.RestorationInterruption{Attempt: attempt, Failure: failure}
	if err := interruption.ValidatePreviousGit(source, authority); err != nil {
		return empty, err
	}
	return GitRestorationFailureSource{
		Interruption: interruption, Attempt: previous,
		Conditions: []keyvalue.Condition{
			{Key: workqueue.TaskKey(task.ID), ModRevision: view.Task.Revision},
			{Key: workqueue.ItemKey(item.ID), ModRevision: view.Item.Revision},
			{Key: workqueue.AttemptKey(attempt.ID), ModRevision: previous.Revision},
			{Key: key, ModRevision: value.ModRevision},
		},
	}, nil
}
