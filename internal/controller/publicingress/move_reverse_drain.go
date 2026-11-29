package publicingress

import (
	"context"

	storage "github.com/AlanD20/groundplane/internal/infra/etcd/publicingress"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

// PrepareMoveReverseDrain observes the live incumbent and counts outstanding
// candidate requests without changing admissions. Only a verified zero can
// be committed as part of destination compensation.
func (service *Service) PrepareMoveReverseDrain(ctx context.Context, task workqueue.TaskSnapshot,
	edge workqueue.ItemSnapshot, revision int64,
) (uint64, workqueue.Change, error) {
	if service.moveObserver == nil || task.Revision <= 0 || edge.Revision <= 0 ||
		revision < max(task.Revision, edge.Revision) {
		return 0, workqueue.Change{}, conflict("Move has no exact restored edge to verify")
	}
	state, err := service.repository.ReadAt(ctx, edge.Item.TargetID, revision)
	if err != nil {
		return 0, workqueue.Change{}, err
	}
	witness, err := service.repository.ReadMoveRestorationAt(
		ctx,
		state,
		task.Task,
		edge.Item,
		revision,
	)
	if err != nil {
		return 0, workqueue.Change{}, err
	}
	if witness.Revision == 0 {
		return 0, workqueue.Change{}, conflict("Move restoration has no settled evidence")
	}
	remaining, err := service.moveObserver.ObserveRestoredCandidateDrain(ctx,
		witness.Record.ReverseDrain(state.Move.SourceReleaseID))
	if err != nil || remaining != 0 {
		return remaining, workqueue.Change{}, err
	}
	change, err := storage.PrepareMoveReverseDrain(state, task, edge, witness)
	return 0, change, err
}
