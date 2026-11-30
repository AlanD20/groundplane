package publicingressoperator

import (
	"context"
	"slices"
	"time"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/ingressexecution"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/recordcodec"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

const gitEdgePruneInputKind = "git-edge-prune-input"

func GitRefreshPruneInputKey(workID string) string {
	return "/v1/execution/git-edge-prune-inputs/" + workID
}

func gitPrunePlanReference(task workexecution.Task, item workexecution.Item,
	plan ingressexecution.RestoredPrivateEdgePrunePlan,
) (workexecution.Input, error) {
	if plan.TaskID != task.ID || plan.HostID != item.TargetID || item.TaskID != task.ID {
		return workexecution.Input{}, conflict(
			"Git edge prune input belongs to another Task or Host",
		)
	}
	digest, err := plan.SHA256()
	if err != nil {
		return workexecution.Input{}, err
	}
	return workexecution.Input{
		ID: ids.DeriveAt(
			ids.KindPlan,
			task.CreatedAt,
			item.ID,
			gitEdgePruneInputKind,
		), SHA256: digest,
	}, nil
}

func (owner *GitRefreshPruneInputs) prepareGitPrunePlan(ctx context.Context, view workqueue.View,
	plan ingressexecution.RestoredPrivateEdgePrunePlan, guards []keyvalue.Condition, at time.Time,
) (workqueue.Change, error) {
	ref, err := gitPrunePlanReference(view.Task.Task, view.Item.Item, plan)
	if err != nil {
		return workqueue.Change{}, err
	}
	raw, err := recordcodec.Encode(gitEdgePruneInputKind, plan)
	if err != nil {
		return workqueue.Change{}, err
	}
	defer clear(raw)
	if len(raw) > keyvalue.MaximumBytes {
		return workqueue.Change{}, conflict("Git edge prune input exceeds its native storage bound")
	}
	ready, err := owner.queue.PrepareGitRefreshPruneInput(ctx, view, ref, guards, at)
	if err != nil || len(ready.Mutations) == 0 {
		return ready, err
	}
	key := GitRefreshPruneInputKey(view.Item.Item.ID)
	storage := workqueue.Change{
		Conditions: []keyvalue.Condition{{Key: key}},
		Mutations: []keyvalue.Mutation{
			{Type: keyvalue.MutationPut, Key: key, Value: slices.Clone(raw)},
		},
	}
	change, err := workqueue.JoinChanges(ready, storage)
	if err != nil {
		keyvalue.ClearMutationValues(ready.Mutations)
		keyvalue.ClearMutationValues(storage.Mutations)
	}
	return change, err
}

// ReadGitRefreshPrunePlan opens the immutable Work input at a fixed revision.
// Reading captured bytes does not authorize a new effect.
func (owner *GitRefreshPruneInputs) ReadGitRefreshPrunePlan(
	ctx context.Context,
	view workqueue.View,
) (
	ingressexecution.RestoredPrivateEdgePrunePlan, keyvalue.Condition, error,
) {
	var empty ingressexecution.RestoredPrivateEdgePrunePlan
	task, item := view.Task.Task, view.Item.Item
	if owner == nil || view.Item.Revision <= 0 || view.ReadRevision < view.Item.Revision ||
		item.Input == nil {
		return empty, keyvalue.Condition{}, conflict(
			"Git edge prune requires its fixed native input",
		)
	}
	request, _, err := owner.ledger.ReadDirectReleaseTaskPreparation(
		ctx,
		view.Task,
		view.ReadRevision,
	)
	if err != nil {
		return empty, keyvalue.Condition{}, err
	}
	if err := request.MatchGitRefreshPruneWork(task, item); err != nil {
		return empty, keyvalue.Condition{}, err
	}
	return owner.readGitPrunePlanRecord(ctx, view)
}

func (owner *GitRefreshPruneInputs) readGitPrunePlanRecord(
	ctx context.Context,
	view workqueue.View,
) (
	ingressexecution.RestoredPrivateEdgePrunePlan, keyvalue.Condition, error,
) {
	var empty ingressexecution.RestoredPrivateEdgePrunePlan
	task, item := view.Task.Task, view.Item.Item
	key := GitRefreshPruneInputKey(item.ID)
	loaded, err := owner.store.GetMany(
		ctx,
		keyvalue.GetManyRequest{Keys: []string{key}, Revision: view.ReadRevision},
	)
	if err != nil {
		return empty, keyvalue.Condition{}, err
	}
	if loaded == nil || loaded.ReadRevision != view.ReadRevision || len(loaded.Values) != 1 {
		return empty, keyvalue.Condition{}, conflict("Git edge prune input snapshot is incomplete")
	}
	defer keyvalue.ClearValues(loaded.Values)
	value := loaded.Values[0]
	if value == nil || value.Key != key || value.ModRevision <= 0 ||
		value.ModRevision > view.Item.Revision {
		return empty, keyvalue.Condition{}, conflict("Git edge prune has no captured plan")
	}
	plan, err := recordcodec.Decode[ingressexecution.RestoredPrivateEdgePrunePlan](
		value.Value,
		gitEdgePruneInputKind,
	)
	if err != nil {
		return empty, keyvalue.Condition{}, err
	}
	ref, err := gitPrunePlanReference(task, item, plan)
	if err != nil || ref != *item.Input {
		return empty, keyvalue.Condition{}, conflict(
			"Git edge prune plan does not match its captured Work digest",
		)
	}
	return plan, keyvalue.Condition{Key: key, ModRevision: value.ModRevision}, nil
}
