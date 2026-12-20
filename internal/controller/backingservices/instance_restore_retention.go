package backingservices

import (
	"context"
	"time"

	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

func (owner *InstanceRestoreWork) RetireWork(ctx context.Context, view workqueue.View,
	at time.Time, final bool,
) (bool, workqueue.Change, error) {
	return owner.changes.PrepareRetention(ctx, view, at, final)
}

func (owner *InstanceRestoreWork) PrepareAttemptRetirement(
	workqueue.View,
	workqueue.AttemptSnapshot,
) (workqueue.Change, error) {
	// Operation receipts are retained until the final Work batch. Native
	// collection owns the attempt, checkpoint and diagnostics keys.
	return workqueue.Change{}, nil
}
