package workqueue

import (
	"context"

	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/recordcodec"
)

// ReadReadyEntry reads the exact queue owner at a Work snapshot's revision.
// Scoped dispatch can use it without scanning or admitting unrelated work.
func (repository *Repository) ReadReadyEntry(ctx context.Context, view View) (QueueEntry, error) {
	item := view.Item.Item
	if item.Phase != workexecution.Ready || view.ReadRevision <= 0 || item.TaskID != view.Task.Task.ID {
		return QueueEntry{}, invalid("execution queue read requires its captured ready item")
	}
	key := QueueKey(item)
	read, err := repository.read(ctx, []string{key}, view.ReadRevision)
	if err != nil {
		return QueueEntry{}, err
	}
	defer keyvalue.ClearValues(read.Values)
	value := read.Values[0]
	if value == nil || value.Key != key || value.ModRevision <= 0 || value.ModRevision > view.ReadRevision {
		return QueueEntry{}, corrupt()
	}
	owner, err := recordcodec.Decode[ClaimOwner](value.Value, "execution_owner")
	if err != nil || owner.TaskID != item.TaskID || owner.WorkItemID != item.ID {
		return QueueEntry{}, corrupt()
	}
	return QueueEntry{TaskID: owner.TaskID, WorkItemID: owner.WorkItemID, Revision: value.ModRevision}, nil
}
