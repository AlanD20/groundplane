package servicelifecycle

import (
	"context"
	"time"

	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/publicingress"
	"github.com/AlanD20/groundplane/internal/infra/etcd/servicelifecyclework"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

func (owner *AgentWork) RetireWork(
	ctx context.Context,
	view workqueue.View,
	at time.Time,
	final bool,
) (bool, workqueue.Change, error) {
	if view.Task.Task.Action == workexecution.ActionMove {
		return owner.move.retireWork(ctx, view, at, final)
	}
	return owner.inputs.PrepareRetention(ctx, view, at, final)
}

func (owner *MoveCleanup) retireWork(
	ctx context.Context,
	view workqueue.View,
	at time.Time,
	final bool,
) (bool, workqueue.Change, error) {
	task, item := view.Task.Task, view.Item.Item
	if task.CollectionStartedAt == nil || task.RetainUntil == nil ||
		at.Before(*task.CollectionStartedAt) || at.Before(*task.RetainUntil) {
		return false, workqueue.Change{}, moveCleanupConflict(
			"Move cleanup history is still retained",
		)
	}
	_, capture, err := owner.loadCleanupInput(ctx, view)
	if err != nil {
		return false, workqueue.Change{}, err
	}
	if task.Validate() != nil || item.Validate() != nil || item.Phase != workexecution.Settled ||
		item.ActiveAttemptID != "" || view.Task.Revision <= 0 || view.Item.Revision <= 0 {
		return false, workqueue.Change{}, moveCleanupConflict(
			"Move cleanup history requires settled Work",
		)
	}
	change := workqueue.Change{Conditions: []keyvalue.Condition{capture,
		{Key: workqueue.TaskKey(task.ID), ModRevision: view.Task.Revision},
		{Key: workqueue.ItemKey(item.ID), ModRevision: view.Item.Revision},
		{Key: etcd.MoveSourceRuntimeKey(task.ID)},
		{Key: publicingress.MoveDrainKey(task.ID)},
	}}
	if final {
		collection, err := workqueue.PrepareWorkCollection(view.Task, view.Item)
		if err != nil {
			return false, workqueue.Change{}, err
		}
		change.Conditions = append(change.Conditions, collection.Conditions...)
		change.Mutations = []keyvalue.Mutation{
			{Type: keyvalue.MutationDelete, Key: capture.Key},
			{Type: keyvalue.MutationDelete, Key: moveCleanupRecoveryPrefix(item.ID), Prefix: true},
			{
				Type:   keyvalue.MutationDelete,
				Key:    servicelifecyclework.ContinuationPrefix(item.ID),
				Prefix: true,
			},
		}
	}
	return true, change, nil
}

func (owner *AgentWork) PrepareAttemptRetirement(
	view workqueue.View,
	snapshot workqueue.AttemptSnapshot,
) (workqueue.Change, error) {
	return servicelifecyclework.PrepareAttemptRetirement(view, snapshot)
}
