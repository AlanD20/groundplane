package gitpreviewcleanup

import (
	"context"

	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/controller/gitpreview"
	"github.com/AlanD20/groundplane/internal/controller/gitpreviewpublication"
	"github.com/AlanD20/groundplane/internal/controller/publicingressoperator"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"github.com/AlanD20/groundplane/pkg/errs"
)

// ReadWithdrawalTask reads the latest native withdrawal accepted for this
// exact generation. Empty means no retained, matching Task is available.
func ReadWithdrawalTask(ctx context.Context, reader gitpreviewpublication.Reader, queue *workqueue.Repository,
	state gitpreview.State, owner gitpreviewpublication.Ownership, revision int64,
) (workqueue.TaskSnapshot, error) {
	var empty workqueue.TaskSnapshot
	lifecycleKey := state.LifecycleKey()
	if state.CleanupAttempt == 0 || owner.LifecycleKey != lifecycleKey || owner.Generation != state.Generation {
		return empty, nil
	}
	journal, err := readWithdrawal(ctx, reader, withdrawalKey(lifecycleKey), revision)
	if err != nil || journal.Revision == 0 {
		return empty, err
	}
	record := journal.Record
	endpoint := Endpoint{HostID: owner.HostID, EnvironmentID: owner.EnvironmentID,
		RouteID: owner.RouteID, Hostname: owner.Hostname}
	if record.LifecycleKey != lifecycleKey || record.Generation != state.Generation || record.Attempt == 0 ||
		record.Attempt > state.CleanupAttempt || record.Endpoint != endpoint || record.Accepted.HostID != endpoint.HostID ||
		record.Accepted.PublicationRevision <= 0 || record.Accepted.Digest == "" {
		return empty, conflict("preview withdrawal journal has a different native owner")
	}
	task, readRevision, err := queue.ReadTask(ctx, record.TaskID, revision)
	if kind, ok := errs.KindOf(err); ok && kind == errs.KindTaskNotFound {
		return empty, nil
	}
	if err != nil {
		return empty, err
	}
	if readRevision != revision || task.Task.Action != publicingressoperator.TaskAction ||
		task.Task.TargetID != endpoint.HostID || task.Task.Scope != (workexecution.Scope{}) ||
		task.Task.ID != record.TaskID {
		return empty, conflict("preview withdrawal Task has a different native owner")
	}
	if task.Task.CollectionStartedAt != nil {
		return empty, nil
	}
	return task, nil
}
