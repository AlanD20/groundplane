package backingservices

import (
	"context"
	"time"

	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/networkreservations"
	"github.com/AlanD20/groundplane/internal/infra/etcd/recordcodec"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

func (repository *Repository) ReadUnassignedManagedPostgresAdoptionAuthority(
	ctx context.Context,
	queue *workqueue.Repository,
	view workqueue.View,
	executor workqueue.ExecutorSnapshot,
	volumeRoot string,
	at time.Time,
) (workqueue.Change, error) {
	task, item := view.Task.Task, view.Item.Item
	actor := executor.Record.Identity
	if task.Stop != nil || item.Phase != workexecution.Ready || !at.Before(task.Deadline) ||
		!at.Before(item.Deadline) ||
		executor.Revision <= 0 ||
		executor.Revision > view.ReadRevision ||
		!executor.Record.AllowsManagedPostgresAdoption() {
		return workqueue.Change{}, invalidManagedPostgresAdoptionWork()
	}
	reserved, publication, guards, err := repository.readUnassignedManagedPostgresAdoption(ctx, queue, view, volumeRoot)
	if err != nil {
		return workqueue.Change{}, err
	}
	defer clear(reserved.plan.PriorBytes)
	if actor != reserved.plan.Preflight.Actor || reserved.plan.Preflight.ObservedAt.After(at) {
		return workqueue.Change{}, invalidManagedPostgresAdoptionWork()
	}
	source, err := reviewedManagedAdoptionFenceGuards(reserved.source,
		networkreservations.ZonePoolRegistryKey(task.Scope.EnvironmentID), publication)
	if err != nil {
		return workqueue.Change{}, err
	}
	executorGuard := keyvalue.Condition{Key: workqueue.ExecutorKey(actor), ModRevision: executor.Revision}
	guards, err = joinManagedAdoptionFenceGuards(guards, source, []keyvalue.Condition{executorGuard})
	if err != nil {
		return workqueue.Change{}, err
	}
	return workqueue.Change{Conditions: guards}, nil
}

func (repository *Repository) PrepareUnassignedManagedPostgresAdoptionRevocation(
	ctx context.Context,
	queue *workqueue.Repository,
	view workqueue.View,
	volumeRoot string,
) (workqueue.Change, error) {
	task := view.Task.Task
	if task.Stop == nil {
		return workqueue.Change{}, invalidManagedPostgresAdoptionWork()
	}
	reserved, publication, guards, err := repository.readUnassignedManagedPostgresAdoption(ctx, queue, view, volumeRoot)
	if err != nil {
		return workqueue.Change{}, err
	}
	defer clear(reserved.plan.PriorBytes)
	plan := reserved.plan
	release, err := networkreservations.NewPlanner(repository.store).PrepareManagedPostgresAdoptionUpstreamRelease(ctx,
		task.Scope.ProjectID, task.Scope.EnvironmentID, plan.Preflight.ConsumerNetworkID, plan.UpstreamNetworkID,
		plan.Preflight.ConsumerSubnet, plan.UpstreamSubnet, view.ReadRevision, publication)
	if err != nil {
		return workqueue.Change{}, err
	}
	return workqueue.JoinChanges(release, workqueue.Change{Conditions: guards, Mutations: []keyvalue.Mutation{
		{Type: keyvalue.MutationDelete, Key: reserved.guard.Key},
	}})
}

func (repository *Repository) readUnassignedManagedPostgresAdoption(ctx context.Context, queue *workqueue.Repository,
	view workqueue.View, volumeRoot string,
) (managedAdoptionReservationSnapshot, int64, []keyvalue.Condition, error) {
	var zero managedAdoptionReservationSnapshot
	task, item := view.Task.Task, view.Item.Item
	if !task.PublicationComplete || task.FinishedAt != nil || task.Action != workexecution.ActionUpdate ||
		item.ID != ManagedPostgresAdoptionWorkID(task) || item.AttemptNumber != 0 || item.ActiveAttemptID != "" ||
		item.Cleanup != workexecution.CleanupNone || (item.Phase != workexecution.Ready && item.Phase != workexecution.Waiting) {
		return zero, 0, nil, invalidManagedPostgresAdoptionWork()
	}
	workKey := ManagedPostgresAdoptionWorkKey(item.ID)
	fence := managedAdoptionFenceKeys(item.ID)
	keys := append([]string{workKey, ManagedPostgresInstallationKey(task.Scope.ProjectID)}, fence[:]...)
	rows, err := readManagedAdoptionFenceRows(ctx, repository, view.ReadRevision, keys...)
	if err != nil {
		return zero, 0, nil, err
	}
	defer keyvalue.ClearValues(rows)
	row := rows[0]
	if row == nil || row.Version != 1 || row.ModRevision > min(view.Task.Revision, view.Item.Revision) {
		return zero, 0, nil, invalidManagedPostgresAdoptionWork()
	}
	guards := []keyvalue.Condition{{Key: workKey, ModRevision: row.ModRevision},
		{Key: workqueue.TaskKey(task.ID), ModRevision: view.Task.Revision},
		{Key: workqueue.ItemKey(item.ID), ModRevision: view.Item.Revision}}
	for index := 1; index < len(rows); index++ {
		if rows[index] != nil {
			return zero, 0, nil, invalidManagedPostgresAdoptionWork()
		}
		guards = append(guards, keyvalue.Condition{Key: keys[index]})
	}
	witness, err := recordcodec.Decode[managedPostgresAdoptionWork](row.Value, managedPostgresAdoptionWorkKind)
	if err != nil {
		return zero, 0, nil, err
	}
	reserved, err := repository.readManagedPostgresAdoptionReservation(ctx, task.Scope.ProjectID, witness.Approved,
		view.ReadRevision, row.ModRevision, volumeRoot)
	if err != nil {
		return zero, 0, nil, err
	}
	locks, err := queue.RequireBackingTaskReservations(ctx, task, view.ReadRevision)
	if err == nil && (witness.validateOwned(task, item, reserved.plan, volumeRoot) != nil ||
		!matchesAdoptionWorkReservations(task.Scope, witness.Consumers, locks, row.ModRevision)) {
		err = invalidManagedPostgresAdoptionWork()
	}
	if err != nil {
		clear(reserved.plan.PriorBytes)
		return zero, 0, nil, err
	}
	guards = append(guards, locks...)
	return reserved, row.ModRevision, append(guards, reserved.guard), nil
}
