package backingservices

import (
	"context"
	"time"

	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/recordcodec"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

// ReadManagedPostgresAdoptionRecoveryAuthority binds the prospective cleanup
// executor to the retained Forward evidence before the queue assigns a slot.
func (repository *Repository) ReadManagedPostgresAdoptionRecoveryAuthority(
	ctx context.Context,
	queue *workqueue.Repository,
	view workqueue.View,
	executor workqueue.ExecutorSnapshot,
	volumeRoot string,
	at time.Time,
) (workqueue.Change, error) {
	var zero workqueue.Change
	task, item := view.Task.Task, view.Item.Item
	actor := executor.Record.Identity
	if repository == nil || queue == nil || keyvalue.ValidateContext(ctx) != nil || !recordcodec.IsCanonicalUTC(at) ||
		view.Task.Revision <= 0 || view.Item.Revision <= 0 || view.ReadRevision < max(view.Task.Revision, view.Item.Revision) ||
		!task.PublicationComplete || task.FinishedAt != nil || task.CollectionStartedAt != nil || task.Action != workexecution.ActionUpdate ||
		item.ID != ManagedPostgresAdoptionWorkID(task) || item.Operation != workexecution.BackingChange ||
		item.Phase != workexecution.Ready || item.ActiveAttemptID != "" || item.AttemptNumber < 1 || item.Input == nil ||
		(item.Cleanup != workexecution.CleanupRequired && item.Cleanup != workexecution.CleanupStopped) ||
		item.Result == nil || at.Before(item.UpdatedAt) || !at.Before(item.Deadline) ||
		actor.HostID != item.Placement.HostID || !executor.Record.AllowsManagedPostgresAdoption() ||
		executor.Revision <= 0 || executor.Revision > view.ReadRevision {
		return zero, invalidManagedPostgresAdoptionWork()
	}
	guards := []keyvalue.Condition{{Key: workqueue.ExecutorKey(actor), ModRevision: executor.Revision},
		{Key: ManagedPostgresInstallationKey(task.Scope.ProjectID)}}
	basis, err := repository.readManagedPostgresAdoptionRecoveryBasis(ctx, queue, view, actor,
		*item.Input, min(view.Task.Revision, view.Item.Revision), volumeRoot, guards)
	if err != nil {
		return zero, err
	}
	defer clear(basis.Reservation.plan.PriorBytes)
	if basis.Forward.Outcome != item.Outcome || basis.BoundaryRef != *item.Result ||
		basis.Forward.FinishedAt.After(at) || actor.Generation < basis.Forward.Executor.Generation {
		return zero, invalidManagedPostgresAdoptionWork()
	}
	if item.AttemptNumber == 1 {
		return workqueue.Change{Conditions: basis.Guards}, nil
	}

	// A continuation consumes the exact takeover receipt that ended the last
	// cleanup attempt. Delivery reopens its full retained cursor before Start.
	_, indexed, err := queue.ReadAttempt(ctx, task.ID, item.ID, item.AttemptNumber, view.ReadRevision)
	if err != nil {
		return zero, err
	}
	prior := indexed.Attempt
	if prior.FinishedAt == nil || prior.FinishedAt.After(at) || prior.Result == nil ||
		prior.Outcome != workexecution.Failed || prior.Direction != workexecution.Recovery ||
		prior.Input != *item.Input || prior.Executor.HostID != actor.HostID || prior.Executor.Generation >= actor.Generation ||
		item.CleanupResult == nil || *item.CleanupResult != *prior.Result ||
		indexed.Revision <= basis.BoundaryRevision || indexed.Revision > view.Item.Revision {
		return zero, invalidManagedPostgresAdoptionWork()
	}
	key := managedAdoptionCompensationTakeoverKey(item.ID, prior.ID)
	rows, err := readManagedAdoptionFenceRows(ctx, repository, view.ReadRevision, key)
	if err != nil {
		return zero, err
	}
	defer keyvalue.ClearValues(rows)
	row := rows[0]
	if row == nil || row.Version != 1 || row.ModRevision != indexed.Revision ||
		managedAdoptionFenceEvidence(*item.Input, row.Value) != *prior.Result {
		return zero, invalidManagedPostgresAdoptionWork()
	}
	guards, err = joinManagedAdoptionFenceGuards(basis.Guards, []keyvalue.Condition{
		{Key: key, ModRevision: row.ModRevision}, {Key: workqueue.AttemptKey(prior.ID), ModRevision: indexed.Revision},
	})
	return workqueue.Change{Conditions: guards}, err
}
