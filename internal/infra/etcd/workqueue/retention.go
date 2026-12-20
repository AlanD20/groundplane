package workqueue

import (
	"time"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/remotefetch"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/gitgroupauthority"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
)

// PrepareCollection must commit before operation-owned pruning begins. A
// concurrent Retry compares the same Task revision, so exactly one can proceed.
func PrepareCollection(task TaskSnapshot, at time.Time) (Change, error) {
	next, err := workexecution.BeginCollection(task.Task, at)
	if err != nil {
		return Change{}, err
	}
	change, err := taskChange(task, next)
	if err != nil {
		return Change{}, err
	}
	// Only the retention owner can remove a released Preview hold. Collection
	// cannot race directly past the pin even if called outside its normal loop.
	change.Conditions = append(change.Conditions, keyvalue.Condition{Key: previewRetentionKey(task.Task.ID)})
	if task.Task.Action == workexecution.ActionDeploy && ids.Validate(ids.KindReleaseGroup, task.Task.TargetID) == nil {
		change.Conditions = append(change.Conditions, keyvalue.Condition{Key: gitGroupTaskRetentionKey(task.Task.ID)})
	}
	if backingRollbackRetentionScope(task.Task) {
		switch task.Task.Action {
		case workexecution.ActionRestore:
			change.Conditions = append(
				change.Conditions,
				keyvalue.Condition{Key: backingRollbackSourceRetentionKey(task.Task.ID)},
			)
		case workexecution.ActionRollback:
			change.Conditions = append(
				change.Conditions,
				keyvalue.Condition{Key: backingRollbackOwnerRetentionKey(task.Task.ID)},
			)
		}
	}
	// Collection makes a captured Fetch unusable before any input or receipt
	// deletion. Repeated collection of the same Task must not advance the epoch.
	if _, eligible := groupFetchRun(task.Task); eligible && task.Task.CollectionStartedAt == nil {
		change.Mutations, err = gitgroupauthority.AppendMutations(change.Mutations,
			gitgroupauthority.Environment(task.Task.Scope.EnvironmentID))
		if err != nil {
			return Change{}, err
		}
	}
	return change, nil
}

func groupFetchRun(task workexecution.Task) (string, bool) {
	if task.Action != workexecution.ActionFetch || task.Actor != workexecution.OperatorActor ||
		task.Scope.EnvironmentID == "" || task.AcceptedIntent == nil || len(task.After) != 0 ||
		task.FinishedAt == nil || task.Outcome != workexecution.Succeeded || !task.PublicationComplete {
		return "", false
	}
	_, requestID, err := remotefetch.ParseGitReference(task.TargetName)
	return requestID, err == nil
}

const retentionPrefix = root + "retention/"
const retentionTimeLayout = "20060102T150405.000000000Z"

func retentionKey(taskID string, until time.Time) string {
	return retentionPrefix + until.UTC().Format(retentionTimeLayout) + "/" + taskID
}

// Completion, Retry and collection use the same Task CAS. Reopening a finished
// Task removes its expiry entry in that write, not through eventual cleanup.
func updateRetentionIndex(change *Change, before, after workexecution.Task) {
	previous, next := "", ""
	if before.RetainUntil != nil {
		previous = retentionKey(before.ID, *before.RetainUntil)
	}
	if after.RetainUntil != nil {
		next = retentionKey(after.ID, *after.RetainUntil)
	}
	if previous == next {
		return
	}
	if previous != "" {
		change.Mutations = append(change.Mutations, keyvalue.Mutation{Type: keyvalue.MutationDelete, Key: previous})
	}
	if next != "" {
		change.Mutations = append(
			change.Mutations,
			keyvalue.Mutation{Type: keyvalue.MutationPut, Key: next, Value: []byte(after.ID)},
		)
	}
}
