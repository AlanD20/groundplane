package backingchange

import (
	"context"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/networkreservations"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

func (repository *Repository) preparePostgresReplicationBeforeBridgeRelease(
	ctx context.Context,
	loaded snapshot,
) (workqueue.Change, error) {
	absence, empty, err := repository.readPostgresReplicationEmptyPreparation(
		ctx,
		loaded.state.WorkID,
		loaded.view.Work.ReadRevision,
	)
	if err != nil {
		return workqueue.Change{}, err
	}
	if !empty {
		return workqueue.Change{}, invalidPostgresReplicationEmptyPreparation()
	}
	release, err := repository.preparePostgresReplicationReviewedBridgeRelease(ctx, loaded)
	if err != nil {
		return workqueue.Change{}, err
	}
	release.Conditions = append(release.Conditions, absence...)
	return release, nil
}

// preparePostgresReplicationReviewedBridgeRelease joins the global allocator
// to a settlement that has independently proved the private bridge absent.
func (repository *Repository) preparePostgresReplicationReviewedBridgeRelease(
	ctx context.Context,
	loaded snapshot,
) (workqueue.Change, error) {
	work := loaded.view.Work
	item, revision := work.Item.Item, work.ReadRevision
	key := postgresReplicationBridgeReviewKey(item.ID)
	rows, err := repository.readExact(ctx, revision, key)
	if err != nil {
		return workqueue.Change{}, err
	}
	defer keyvalue.ClearValues(rows)
	publication := loaded.state.LockRevision
	if publication == 0 {
		publication = loaded.stateRevision
	}
	bridge, err := decode[storedPostgresReplicationBridgeReview](
		postgresReplicationBridgeReviewKind,
		rows[0],
		key,
		revision,
	)
	if err != nil || rows[0].Version != 1 || rows[0].ModRevision != publication ||
		loaded.state.Plan.Operation != change.ChangeRuntime ||
		bridge.WorkID != item.ID ||
		bridge.TaskID != item.TaskID ||
		bridge.HostID != item.Placement.HostID ||
		bridge.Plan != loaded.state.Cutover.Plan {
		return workqueue.Change{}, invalidPostgresReplicationBridge()
	}
	release, err := networkreservations.NewPlanner(repository.store).
		PreparePostgresReplicationBridgeRelease(ctx, item.ID, bridge.Topology, revision)
	if err != nil {
		return workqueue.Change{}, err
	}
	release.Conditions = append(release.Conditions, keyvalue.Condition{Key: key, ModRevision: publication})
	return release, nil
}
