package backingservices

import (
	"context"

	"github.com/AlanD20/groundplane/internal/common/workexecution"
	native "github.com/AlanD20/groundplane/internal/infra/etcd/backingchange"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

func (owner *InstanceRestoreWork) commitPostgresPreparationRecoveryCheckpoint(
	ctx context.Context, ref native.AttemptRef, actor workexecution.Identity, transaction workqueue.Change,
	session []keyvalue.Condition, predecessorRevision, replayRevision int64,
) (int64, error) {
	revision, handled, err := owner.changes.CommitInterruptedPostgresReplicationAfterStandbyCheckpoint(
		ctx, ref, actor, transaction, session, predecessorRevision, replayRevision)
	if handled || err != nil {
		return revision, err
	}
	return owner.commitInstanceCheckpoint(ctx, transaction, session, predecessorRevision, replayRevision)
}
