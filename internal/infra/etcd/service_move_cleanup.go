package etcd

import (
	"context"

	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/publicingress"
	"github.com/AlanD20/groundplane/internal/infra/serviceruntimerecord"
	"github.com/AlanD20/groundplane/pkg/errs"
)

// MoveSourceCleanup carries the old host-local artifact, the drain proof, and
// fixed-revision comparisons for the transaction granting removal authority.
type MoveSourceCleanup struct {
	Source     serviceruntimerecord.Record
	Drain      publicingress.MoveDrain
	Conditions []keyvalue.Condition
}

func (ledger *ReleaseLedger) LoadMoveSourceCleanup(ctx context.Context, edgeHostID, taskID string,
	revision int64,
) (MoveSourceCleanup, error) {
	var empty MoveSourceCleanup
	repository := publicingress.NewRepository(ledger.store)
	state, err := repository.ReadAt(ctx, edgeHostID, revision)
	if err != nil {
		return empty, err
	}
	if state.Move == nil || state.Move.TaskID != taskID {
		return empty, errs.New(errs.KindStateConflict, "source cleanup requires the Task's held edge")
	}
	drain, err := repository.ReadMoveDrainAt(ctx, state, revision)
	if err != nil {
		return empty, err
	}
	if drain.Revision <= 0 {
		return empty, errs.New(errs.KindResourceInUse, "source cleanup is waiting for the old Release to drain")
	}
	move := *state.Move
	retained, err := ledger.LoadMoveSourceRuntime(ctx, move, revision)
	if err != nil {
		return empty, err
	}
	runtimes, err := ledger.LoadAcknowledgedServiceRuntimesAtRevision(
		ctx,
		move.EnvironmentID,
		[]string{move.ServiceID},
		revision,
	)
	if err != nil {
		return empty, err
	}
	destination := runtimes[0]
	// Edge acknowledgement published both runtimes atomically. A later serving
	// change cannot reuse retirement permission from that transition.
	if retained.Revision != state.Revision || destination.Revision != retained.Revision ||
		destination.Record.Source.TaskID != taskID || destination.Record.Source.Executor.HostID != move.DestinationHostID ||
		destination.Record.Runtime.ReleaseID == move.SourceReleaseID {
		return empty, errs.New(errs.KindStateConflict, "source cleanup no longer matches the promoted destination")
	}
	return MoveSourceCleanup{Source: retained.Record, Drain: drain.Record, Conditions: []keyvalue.Condition{
		{Key: publicingress.Key(edgeHostID), ModRevision: state.Revision},
		{Key: publicingress.MoveDrainKey(taskID), ModRevision: drain.Revision},
		{Key: MoveSourceRuntimeKey(taskID), ModRevision: retained.Revision},
		{Key: serviceruntimerecord.Key(move.ServiceID), ModRevision: destination.Revision},
	}}, nil
}
