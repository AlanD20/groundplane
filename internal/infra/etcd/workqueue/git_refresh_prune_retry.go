package workqueue

import (
	"context"
	"time"

	"github.com/AlanD20/groundplane/internal/common/ingressexecution"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/recordcodec"
)

// PrepareUnstartedGitPruneRetry requeues the exact failed Forward attempt
// without releasing protected effects or bypassing the host's Forward fence.
// The prune owner joins the sealed input, manifest, and absent Start marker.
func (repository *Repository) PrepareUnstartedGitPruneRetry(ctx context.Context, view View,
	previous AttemptSnapshot, decision workexecution.RetryDecision, at time.Time,
) (Change, error) {
	task, item := view.Task.Task, view.Item.Item
	if !workexecution.IsGitRefreshPrune(task, item) || !validGitCompensationView(view, at) ||
		previous.Revision <= 0 || previous.Revision != view.Item.Revision {
		return Change{}, invalid("Git edge prune Retry requires its versioned no-Start result")
	}
	current, saved, err := repository.ReadAttempt(
		ctx,
		task.ID,
		item.ID,
		item.AttemptNumber,
		view.ReadRevision,
	)
	if err != nil {
		return Change{}, err
	}
	prior := saved.Attempt
	if current.Task.Revision != view.Task.Revision || current.Item.Revision != view.Item.Revision ||
		saved.Revision != previous.Revision || !workexecution.SameAssignment(prior, previous.Attempt) ||
		prior.StartedAt != nil || previous.Attempt.StartedAt != nil || prior.FinishedAt == nil ||
		previous.Attempt.FinishedAt == nil || !prior.FinishedAt.Equal(*previous.Attempt.FinishedAt) ||
		prior.Result == nil || previous.Attempt.Result == nil || *prior.Result != *previous.Attempt.Result ||
		prior.Outcome != previous.Attempt.Outcome {
		return Change{}, invalid("Git edge prune Retry differs from its latest recorded attempt")
	}
	expected, err := ingressexecution.ResultReference(
		prior,
		ingressexecution.Report{Result: ingressexecution.Uncertain},
	)
	if err != nil || expected != *prior.Result {
		return Change{}, invalid("Git edge prune Retry has no exact never-started failure result")
	}
	updated, next, err := workexecution.RetryUnstartedGitPrune(task, item, prior, decision, at)
	if err != nil {
		return Change{}, err
	}
	restoration, edge, err := repository.readGitPruneDependencies(ctx, view)
	if err != nil {
		return Change{}, err
	}
	guards, err := repository.gitPruneEffectGuards(ctx, view, restoration, edge)
	if err != nil {
		return Change{}, err
	}
	ownership, err := repository.readGitPruneRetryOwnership(ctx, view, prior)
	if err != nil {
		return Change{}, err
	}
	change, err := prepareReadyChange(view.Item, next)
	if err != nil {
		return Change{}, err
	}
	parent, err := taskChange(view.Task, updated)
	if err != nil {
		keyvalue.ClearMutationValues(change.Mutations)
		return Change{}, err
	}
	change.Conditions = append(change.Conditions, guards...)
	change.Conditions = append(change.Conditions, ownership...)
	change.Conditions = append(change.Conditions, parent.Conditions...)
	change.Mutations = append(change.Mutations, parent.Mutations...)
	return change, nil
}

func (repository *Repository) readGitPruneRetryOwnership(
	ctx context.Context,
	view View,
	prior workexecution.Attempt,
) (
	[]keyvalue.Condition, error,
) {
	item := view.Item.Item
	keys := []string{
		HostEffectKey(
			item.Placement.HostID,
			item.ID,
		), CheckpointKey(prior.ID), AttemptKey(prior.ID),
		AttemptIndexKey(item.ID, prior.Number),
	}
	for _, claim := range item.Claims {
		keys = append(keys, ClaimKey(claim))
	}
	read, err := repository.read(ctx, keys, view.ReadRevision)
	if err != nil {
		return nil, err
	}
	defer keyvalue.ClearValues(read.Values)
	effect, err := readHostEffect(read.Values[0], item, true)
	if err != nil {
		return nil, err
	}
	if read.Values[1] != nil || keyvalue.RevisionOf(read.Values[2]) != view.Item.Revision ||
		keyvalue.RevisionOf(read.Values[3]) == 0 {
		return nil, invalid(
			"Git edge prune must retain its attempt index and have no execution checkpoint",
		)
	}
	guards := []keyvalue.Condition{
		{
			Key:         keys[0],
			ModRevision: effect.Revision,
		}, {Key: keys[1]}, {Key: keys[2], ModRevision: view.Item.Revision},
		{Key: keys[3], ModRevision: read.Values[3].ModRevision},
	}
	owner := ClaimOwner{TaskID: item.TaskID, WorkItemID: item.ID}
	for index, value := range read.Values[4:] {
		key := keys[index+4]
		if value == nil || value.Key != key || value.ModRevision <= 0 {
			return nil, invalid("Git edge prune Retry lost its claim")
		}
		current, err := recordcodec.Decode[ClaimOwner](value.Value, "execution_claim")
		if err != nil || current != owner {
			return nil, invalid("Git edge prune Retry does not own its claim")
		}
		guards = append(guards, keyvalue.Condition{Key: key, ModRevision: value.ModRevision})
	}
	return guards, nil
}

func retainsGitPruneRetryEffect(
	task workexecution.Task,
	item workexecution.Item,
	direction workexecution.Direction,
) bool {
	return direction == workexecution.Forward && item.Input != nil && item.AttemptNumber > 0 &&
		workexecution.IsGitRefreshPrune(task, item)
}
