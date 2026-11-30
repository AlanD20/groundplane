package workqueue

import (
	"context"

	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/recordcodec"
	"github.com/AlanD20/groundplane/pkg/errs"
)

// RequireSoleMaintenanceSlot checks all reservations on the exact Host,
// including those left behind by previous executor generations.
func (repository *Repository) RequireSoleMaintenanceSlot(
	ctx context.Context, attempt workexecution.Attempt, revision int64,
) error {
	if attempt.Validate() != nil || attempt.Executor.Executor != workexecution.Agent || revision <= 0 {
		return invalid("maintenance slot proof requires a captured Agent assignment and a fixed revision")
	}
	read, err := repository.store.Range(ctx, keyvalue.RangeRequest{
		Prefix: SlotsPrefix(attempt.Executor), Limit: 2, Revision: revision,
	})
	if err != nil {
		return err
	}
	if read == nil || read.ReadRevision != revision {
		return corrupt()
	}
	defer keyvalue.ClearRangeValues(read.Values)
	if read.More || len(read.Values) != 1 {
		return errs.New(
			errs.KindResourceInUse,
			"maintenance requires the pinned assignment as the only Host reservation",
		)
	}
	slot, err := recordcodec.Decode[Slot](read.Values[0].Value, "execution_slot")
	if err != nil {
		return corrupt()
	}
	if slot.TaskID != attempt.TaskID || slot.WorkItemID != attempt.WorkItemID || slot.AttemptID != attempt.ID {
		return errs.New(errs.KindResourceInUse, "maintenance Host reservation differs from the pinned assignment")
	}
	return nil
}
