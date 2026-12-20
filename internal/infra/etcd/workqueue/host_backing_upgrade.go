package workqueue

import (
	"context"
	"strconv"
	"strings"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/recordcodec"
)

// HostBackingRecoveryUpgradeWindow checks every occupied slot and retained
// effect at the same revision. The caller separately owns the paused admission
// and authenticated process quiescence. It does not release any reservation.
func (repository *Repository) HostBackingRecoveryUpgradeWindow(
	ctx context.Context,
	identity workexecution.Identity,
	revision int64,
	qualify func(context.Context, View, workexecution.Attempt, workexecution.Identity) (bool, error),
) (bool, error) {
	if identity.Validate() != nil || identity.Executor != workexecution.Agent || revision <= 0 || qualify == nil {
		return false, invalid("Backing recovery upgrade requires a fixed Agent and operation owner")
	}
	slots, err := repository.readBackingUpgradeSlots(ctx, identity, revision)
	if err != nil {
		return false, err
	}
	after := ""
	for {
		page, err := repository.HostActivity(ctx, identity.HostID, after, 64, revision)
		if err != nil {
			return false, err
		}
		for _, view := range page.Work {
			item := view.Item.Item
			slot, found := slots[item.ID]
			if !found || slot.TaskID != item.TaskID || slot.AttemptID != item.ActiveAttemptID ||
				item.Operation != workexecution.BackingChange || item.Phase != workexecution.Running ||
				item.ActiveAttemptID == "" || item.Input == nil || len(item.Claims) == 0 {
				return false, nil
			}
			_, latest, err := repository.ReadAttempt(ctx, item.TaskID, item.ID, item.AttemptNumber, revision)
			if err != nil {
				return false, err
			}
			attempt := latest.Attempt
			if attempt.ID != slot.AttemptID || attempt.Executor.Executor != workexecution.Agent ||
				attempt.Executor.AgentID != identity.AgentID || attempt.Executor.HostID != identity.HostID ||
				attempt.Executor.Generation >= identity.Generation || attempt.StartedAt == nil || attempt.FinishedAt != nil ||
				attempt.Direction != workexecution.Forward || attempt.Input != *item.Input {
				return false, nil
			}
			if _, err := repository.readResourceClaimGuards(ctx, item, revision); err != nil {
				return false, err
			}
			ok, err := qualify(ctx, view, attempt, identity)
			if err != nil || !ok {
				return false, err
			}
			delete(slots, item.ID)
		}
		if !page.More {
			return len(slots) == 0, nil
		}
		after = page.LastID
	}
}

func (repository *Repository) readBackingUpgradeSlots(ctx context.Context, identity workexecution.Identity,
	revision int64,
) (map[string]Slot, error) {
	prefix := SlotsPrefix(identity)
	read, err := repository.store.Range(
		ctx,
		keyvalue.RangeRequest{Prefix: prefix, Limit: maximumExecutorCapacity, Revision: revision},
	)
	if err != nil {
		return nil, err
	}
	if read == nil || read.ReadRevision != revision || len(read.Values) > maximumExecutorCapacity || read.More {
		return nil, corrupt()
	}
	defer keyvalue.ClearRangeValues(read.Values)
	slots := make(map[string]Slot, len(read.Values))
	for _, row := range read.Values {
		suffix, found := strings.CutPrefix(row.Key, prefix)
		index, err := strconv.ParseUint(suffix, 10, 16)
		if !found || err != nil || index >= maximumExecutorCapacity || row.Key != SlotKey(identity, uint16(index)) ||
			row.ModRevision <= 0 || row.ModRevision > revision {
			return nil, corrupt()
		}
		slot, err := recordcodec.Decode[Slot](row.Value, "execution_slot")
		if err != nil || validateOwner(ClaimOwner{TaskID: slot.TaskID, WorkItemID: slot.WorkItemID}) != nil ||
			ids.Validate(ids.KindAttempt, slot.AttemptID) != nil || slots[slot.WorkItemID] != (Slot{}) {
			return nil, corrupt()
		}
		slots[slot.WorkItemID] = slot
	}
	return slots, nil
}
