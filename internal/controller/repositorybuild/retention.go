package repositorybuild

import (
	"context"
	"time"

	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"github.com/AlanD20/groundplane/pkg/errs"
)

func (service *Service) RetireWork(
	ctx context.Context,
	view workqueue.View,
	at time.Time,
	final bool,
) (bool, workqueue.Change, error) {
	task, item := view.Task.Task, view.Item.Item
	if task.CollectionStartedAt == nil || task.FinishedAt == nil || task.RetainUntil == nil ||
		at.Before(*task.RetainUntil) ||
		item.Phase != workexecution.Settled ||
		item.ActiveAttemptID != "" ||
		item.Result == nil ||
		(item.Cleanup != workexecution.CleanupNone && item.Cleanup != workexecution.CleanupComplete) {
		return false, workqueue.Change{}, errs.New(
			errs.KindStateConflict,
			"repository Build collection requires expired and settled work",
		)
	}
	_, capture, err := service.loadCapture(ctx, item, view.ReadRevision)
	if err != nil {
		return false, workqueue.Change{}, err
	}
	change := workqueue.Change{Conditions: []keyvalue.Condition{capture}}
	if final {
		change.Mutations = []keyvalue.Mutation{{Type: keyvalue.MutationDelete, Key: capture.Key}}
	}
	return true, change, nil
}

func (service *Service) PrepareAttemptRetirement(
	view workqueue.View,
	snapshot workqueue.AttemptSnapshot,
) (workqueue.Change, error) {
	item, attempt := view.Item.Item, snapshot.Attempt
	if item.Operation != workexecution.RepositoryBuild || item.Input == nil || attempt.Input != *item.Input ||
		attempt.Executor.Executor != workexecution.Controller {
		return workqueue.Change{}, errs.New(errs.KindStateConflict, "repository Build attempt differs from its capture")
	}
	change, err := workqueue.PrepareAttemptCollection(view.Task, view.Item, snapshot)
	if err != nil {
		return workqueue.Change{}, err
	}
	return workqueue.Change{Conditions: change.Conditions, Mutations: []keyvalue.Mutation{
		{Type: keyvalue.MutationDelete, Key: resultKey(attempt.ID)},
	}}, nil
}
