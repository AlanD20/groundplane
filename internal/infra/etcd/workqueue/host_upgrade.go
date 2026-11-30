package workqueue

import (
	"context"

	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
)

// HostUpgradeWindow distinguishes retained recovery ownership from occupied
// execution capacity. It does not prove that host processes have stopped: the
// caller must also obtain fresh executor evidence while assignments are paused.
// Removal continues to require HostIdle and complete effect settlement.
func (repository *Repository) HostUpgradeWindow(
	ctx context.Context,
	identity workexecution.Identity,
	revision int64,
) (bool, bool, error) {
	return repository.hostUpgradeWindow(ctx, identity, revision, nil)
}

// ControllerUpgradeWindow can also carry a stopped Environment removal
// through a same-channel Controller update with the existing Agent image.
// The operation owner must verify the sealed input and durable failure.
func (repository *Repository) ControllerUpgradeWindow(
	ctx context.Context,
	identity workexecution.Identity,
	revision int64,
	qualifyRemoval func(context.Context, View, workexecution.Attempt) (bool, error),
) (bool, bool, error) {
	return repository.hostUpgradeWindow(ctx, identity, revision, qualifyRemoval)
}

func (repository *Repository) hostUpgradeWindow(
	ctx context.Context,
	identity workexecution.Identity,
	revision int64,
	qualifyRemoval func(context.Context, View, workexecution.Attempt) (bool, error),
) (bool, bool, error) {
	if identity.Validate() != nil || identity.Executor != workexecution.Agent || revision <= 0 {
		return false, false, invalid("host upgrade read requires a fixed binding revision")
	}
	read, err := repository.store.Range(ctx, keyvalue.RangeRequest{
		Prefix: SlotsPrefix(workexecution.Identity{Executor: workexecution.Agent, HostID: identity.HostID}),
		Limit:  1, Revision: revision,
	})
	if err != nil {
		return false, false, err
	}
	if read == nil || read.ReadRevision != revision || len(read.Values) > 1 {
		return false, false, corrupt()
	}
	busy := len(read.Values) != 0 || read.More
	keyvalue.ClearRangeValues(read.Values)
	if busy {
		return false, false, nil
	}
	retained, after := false, ""
	for {
		page, err := repository.HostActivity(ctx, identity.HostID, after, 64, revision)
		if err != nil {
			return false, false, err
		}
		for _, view := range page.Work {
			retained = true
			item := view.Item.Item
			stoppedRemoval := item.Operation == workexecution.Hierarchy && qualifyRemoval != nil &&
				item.Cleanup == workexecution.CleanupStopped
			if (item.Operation != workexecution.EntryConfiguration && !stoppedRemoval) ||
				item.Phase != workexecution.Attention || item.ActiveAttemptID != "" || item.Input == nil ||
				(item.Cleanup != workexecution.CleanupRequired && item.Cleanup != workexecution.CleanupStopped) {
				return false, retained, nil
			}
			_, latest, err := repository.ReadAttempt(ctx, item.TaskID, item.ID, item.AttemptNumber, revision)
			if err != nil {
				return false, false, err
			}
			attempt := latest.Attempt
			if attempt.FinishedAt == nil || attempt.Result == nil || attempt.Input != *item.Input ||
				attempt.Executor.HostID != identity.HostID || attempt.Executor.AgentID != identity.AgentID ||
				attempt.Executor.Generation > identity.Generation {
				return false, retained, nil
			}
			if stoppedRemoval {
				if attempt.StartedAt == nil || attempt.Outcome != workexecution.Failed {
					return false, retained, nil
				}
				if _, err := repository.readResourceClaimGuards(ctx, item, revision); err != nil {
					return false, retained, err
				}
				qualified, err := qualifyRemoval(ctx, view, attempt)
				if err != nil || !qualified {
					return false, retained, err
				}
			}
		}
		if !page.More {
			return true, retained, nil
		}
		after = page.LastID
	}
}
