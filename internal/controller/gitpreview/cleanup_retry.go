package gitpreview

import (
	"context"

	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"github.com/AlanD20/groundplane/pkg/errs"
)

// observeCleanupRetry resumes only after the existing native Task Retry
// action changes the same exact Task. It never grants a new native attempt.
func (coordinator *Coordinator) observeCleanupRetry(ctx context.Context, basis Snapshot) (Progress, error) {
	failed := Progress{Stage: StageCleanupFailed, Status: NativeFailed}
	state := basis.state
	if state.CleanupFailureTaskID == "" {
		return failed, nil
	}
	task, _, err := coordinator.tasks.ReadTask(ctx, state.CleanupFailureTaskID, 0)
	if err != nil {
		if kind, _ := errs.KindOf(err); kind == errs.KindTaskNotFound {
			return failed, nil
		}
		return failed, err
	}
	if task.Task.ID != state.CleanupFailureTaskID || task.Revision < state.CleanupFailureRevision {
		return failed, nativeMismatch()
	}
	if task.Revision == state.CleanupFailureRevision || task.Task.ExpectedItems == 0 ||
		task.Task.CollectionStartedAt != nil ||
		task.Task.FinishedAt != nil && task.Task.Outcome != workexecution.Succeeded {
		return failed, nil
	}
	resumed, err := coordinator.repository.retryCleanup(ctx, basis, []keyvalue.Condition{
		{Key: workqueue.TaskKey(task.Task.ID), ModRevision: task.Revision},
	})
	if err != nil {
		return failed, err
	}
	return coordinator.cleanup(ctx, resumed, resumed.state)
}
