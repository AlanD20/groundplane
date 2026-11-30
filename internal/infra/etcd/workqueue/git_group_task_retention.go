package workqueue

import (
	"context"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
)

func gitGroupTaskRetentionKey(taskID string) string {
	return root + "git-group-task-retention/" + taskID
}

// PrepareGitGroupTaskRetention returns the one write joined to the native
// Task's original acceptance. Its absence compare on TaskKey also establishes
// that no other acceptance has published a marker for this immutable Task ID.
func PrepareGitGroupTaskRetention(taskID, runID string) (Change, error) {
	if ids.Validate(ids.KindTask, taskID) != nil || ids.Validate(ids.KindOperation, runID) != nil {
		return Change{}, invalid("Git Group Task retention identity is invalid")
	}
	return Change{Mutations: []keyvalue.Mutation{{
		Type: keyvalue.MutationPut, Key: gitGroupTaskRetentionKey(taskID), Value: []byte(runID),
	}}}, nil
}

// PrepareGitGroupTaskRetentionRelease consumes the accepted Task's hold. Join
// this fragment with the revisioned Group execution write that records the
// ordered Releases or consumes an authenticated terminal failure.
func PrepareGitGroupTaskRetentionRelease(ctx context.Context, reader interface {
	GetMany(context.Context, keyvalue.GetManyRequest) (*keyvalue.GetManyResult, error)
}, taskID, runID string, taskGuard keyvalue.Condition,
) (Change, error) {
	if ids.Validate(ids.KindTask, taskID) != nil || ids.Validate(ids.KindOperation, runID) != nil ||
		taskGuard.Key != TaskKey(taskID) || taskGuard.ModRevision <= 0 || taskGuard.Prefix {
		return Change{}, invalid("Git Group retention release requires its exact terminal Task")
	}
	key := gitGroupTaskRetentionKey(taskID)
	read, err := reader.GetMany(ctx, keyvalue.GetManyRequest{Keys: []string{key}})
	if err != nil {
		return Change{}, err
	}
	if read == nil || read.ReadRevision < taskGuard.ModRevision || len(read.Values) != 1 {
		return Change{}, corrupt()
	}
	defer keyvalue.ClearValues(read.Values)
	pin := read.Values[0]
	if pin == nil || pin.Key != key || string(pin.Value) != runID ||
		pin.ModRevision <= 0 || pin.ModRevision > taskGuard.ModRevision {
		return Change{}, invalid("Git Group retention does not match the accepted Task and Group Run")
	}
	return Change{
		Conditions: []keyvalue.Condition{taskGuard, {Key: key, ModRevision: pin.ModRevision}},
		Mutations:  []keyvalue.Mutation{{Type: keyvalue.MutationDelete, Key: key}},
	}, nil
}
