package backingservices

import (
	"context"
	"time"

	"github.com/AlanD20/groundplane/internal/common/workexecution"
	backingrecords "github.com/AlanD20/groundplane/internal/infra/etcd/backingservices"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"github.com/AlanD20/groundplane/pkg/errs"
)

// PrepareFinish binds public Task and protected replay completion to settled
// Backing restore work. Runtime publication remains in the serving transaction.
func (owner *InstanceRestoreWork) PrepareFinish(ctx context.Context, finished workqueue.FinishedWork, _ time.Time,
) (workqueue.Change, error) {
	if owner == nil || owner.changes == nil {
		return workqueue.Change{}, errs.New(errs.KindInternal, "Backing Service restore completion is not configured")
	}
	task := finished.Task.Task
	if task.Action == workexecution.ActionUpdate && len(finished.Items) == 1 &&
		finished.Items[0].Item.ID == backingrecords.ManagedPostgresAdoptionWorkID(task) {
		if owner.managedAdoptionFence == nil {
			return workqueue.Change{}, invalidManagedPostgresAdoptionAdmission()
		}
		return owner.managedAdoptionFence.backings.PrepareManagedPostgresAdoptionTaskFinish(ctx, owner.queue, finished)
	}
	if finished.Task.Task.Action == workexecution.ActionRollback {
		if finished.Task.Task.Progress != (workexecution.Progress{Succeeded: 1}) {
			return owner.changes.PreparePostgresRollbackNoEffectTaskFinish(ctx, finished)
		}
		return owner.changes.PreparePostgresRollbackTaskFinish(ctx, finished)
	}
	return owner.changes.PrepareInstanceTaskFinish(ctx, finished)
}
