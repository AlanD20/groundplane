package publicingressoperator

import (
	"context"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/ingressexecution"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/recordcodec"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

const gitPruneStartKind = "git-edge-prune-start"

type gitPruneStart struct {
	AttemptID     string `json:"attempt_id"`
	AttemptNumber uint64 `json:"attempt_number"`
}

func gitPruneStartKey(workID string) string {
	return "/v1/execution/git-edge-prune-starts/" + workID
}

func stageGitPruneStart(
	change workqueue.Change,
	attempt workexecution.Attempt,
) (workqueue.Change, error) {
	value, err := recordcodec.Encode(
		gitPruneStartKind,
		gitPruneStart{AttemptID: attempt.ID, AttemptNumber: attempt.Number},
	)
	if err != nil {
		return workqueue.Change{}, err
	}
	change.Mutations = append(change.Mutations, keyvalue.Mutation{
		Type: keyvalue.MutationPut, Key: gitPruneStartKey(attempt.WorkItemID), Value: value,
	})
	return change, nil
}

func (owner *GitRefreshPruneInputs) readGitPruneStart(ctx context.Context, view workqueue.View) (
	gitPruneStart, keyvalue.Condition, error,
) {
	var empty gitPruneStart
	key := gitPruneStartKey(view.Item.Item.ID)
	loaded, err := owner.store.GetMany(
		ctx,
		keyvalue.GetManyRequest{Keys: []string{key}, Revision: view.ReadRevision},
	)
	if err != nil {
		return empty, keyvalue.Condition{}, err
	}
	if loaded == nil || loaded.ReadRevision != view.ReadRevision || len(loaded.Values) != 1 {
		return empty, keyvalue.Condition{}, conflict("Git edge prune Start snapshot is incomplete")
	}
	defer keyvalue.ClearValues(loaded.Values)
	value := loaded.Values[0]
	if value == nil {
		return empty, keyvalue.Condition{Key: key}, nil
	}
	start, err := recordcodec.Decode[gitPruneStart](value.Value, gitPruneStartKind)
	if err != nil || value.Key != key || value.ModRevision <= 0 || value.ModRevision > view.Item.Revision ||
		ids.Validate(ids.KindAttempt, start.AttemptID) != nil ||
		start.AttemptNumber == 0 ||
		start.AttemptNumber > view.Item.Item.AttemptNumber {
		return empty, keyvalue.Condition{}, conflict("Git edge prune has an invalid saved Start")
	}
	return start, keyvalue.Condition{Key: key, ModRevision: value.ModRevision}, nil
}

func (owner *GitRefreshPruneInputs) authorizeGitPruneDirection(
	ctx context.Context,
	view workqueue.View,
	direction workexecution.Direction,
) ([]keyvalue.Condition, workqueue.AttemptSnapshot, error) {
	item := view.Item.Item
	start, guard, err := owner.readGitPruneStart(ctx, view)
	var empty workqueue.AttemptSnapshot
	if err != nil {
		return nil, empty, err
	}
	if direction == workexecution.Forward && guard.ModRevision == 0 &&
		item.Cleanup == workexecution.CleanupNone {
		return []keyvalue.Condition{guard}, empty, nil
	}
	recoverable := item.Cleanup == workexecution.CleanupRequired || item.Cleanup == workexecution.CleanupStopped ||
		item.Cleanup == workexecution.CleanupRunning
	if direction != workexecution.Recovery || guard.ModRevision == 0 || item.Result == nil || !recoverable {
		return nil, empty, conflict(
			"Git edge prune attempt does not match its original Start authority",
		)
	}
	_, opened, err := owner.queue.ReadAttempt(
		ctx,
		item.TaskID,
		item.ID,
		start.AttemptNumber,
		view.ReadRevision,
	)
	if err != nil {
		return nil, empty, err
	}
	prior := opened.Attempt
	expected, err := gitPruneUncertainReference(prior)
	if err != nil || opened.Revision <= guard.ModRevision || prior.ID != start.AttemptID ||
		prior.StartedAt == nil || prior.FinishedAt == nil || prior.Outcome != workexecution.Failed ||
		prior.Direction != workexecution.Forward || prior.Result == nil || *prior.Result != expected ||
		*item.Result != expected || item.Input == nil || *item.Input != prior.Input || prior.Executor.HostID != item.TargetID {
		return nil, empty, conflict("Git edge prune Recovery has no exact started failed Forward")
	}
	return []keyvalue.Condition{
		guard,
		{Key: workqueue.AttemptKey(prior.ID), ModRevision: opened.Revision},
	}, opened, nil
}

func gitPruneUncertainReference(attempt workexecution.Attempt) (workexecution.Input, error) {
	return ingressexecution.ResultReference(
		attempt,
		ingressexecution.Report{Result: ingressexecution.Uncertain},
	)
}
