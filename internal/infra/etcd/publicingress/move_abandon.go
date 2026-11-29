package publicingress

import (
	"context"

	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/recordcodec"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"github.com/AlanD20/groundplane/pkg/errs"
)

// PrepareMoveAbandonment releases the unchanged incumbent edge. Its caller
// must join conclusive destination-absence evidence. The Task revision makes
// this transition incompatible with an intervening edge Start grant.
func (repository *Repository) PrepareMoveAbandonment(ctx context.Context, edgeHostID string,
	reservation MoveReservation, task workqueue.TaskSnapshot, revision int64,
) (workqueue.Change, error) {
	if task.Revision <= 0 || revision < task.Revision || task.Task.Validate() != nil ||
		task.Task.Action != workexecution.ActionMove || task.Task.ID != reservation.TaskID ||
		task.Task.TargetID != reservation.ServiceID || task.Task.Scope.EnvironmentID != reservation.EnvironmentID ||
		task.Task.Stop == nil || task.Task.MoveCutover != nil || task.Task.FinishedAt != nil {
		return workqueue.Change{}, errs.New(
			errs.KindStateConflict,
			"move abandonment requires its stopped pre-cutover Task",
		)
	}
	state, err := repository.ReadAt(ctx, edgeHostID, revision)
	if err != nil {
		return workqueue.Change{}, err
	}
	if state.Revision <= 0 || state.Move == nil || *state.Move != reservation ||
		state.Pending != nil || !reservation.MatchesSource(state) {
		return workqueue.Change{}, errs.New(
			errs.KindStateConflict,
			"move abandonment cannot release a changed edge",
		)
	}
	return prepareMoveAbandonmentState(state, task)
}

// PrepareRestoredMoveAbandonment releases the held incumbent only after the
// exact restoration and reverse-drain records prove candidate admissions ended.
// The caller must join the destination and source retirement waiver receipts.
func (repository *Repository) PrepareRestoredMoveAbandonment(
	ctx context.Context,
	edgeHostID string,
	reservation MoveReservation,
	task workqueue.TaskSnapshot,
	edge workqueue.ItemSnapshot,
	revision int64,
) (workqueue.Change, error) {
	if task.Revision <= 0 || edge.Revision <= 0 || revision < max(task.Revision, edge.Revision) ||
		task.Task.Validate() != nil || task.Task.Action != workexecution.ActionMove ||
		task.Task.ID != reservation.TaskID || task.Task.TargetID != reservation.ServiceID ||
		task.Task.Scope.EnvironmentID != reservation.EnvironmentID ||
		task.Task.Stop != nil || task.Task.MoveCutover == nil || task.Task.FinishedAt != nil {
		return workqueue.Change{}, invalidMoveRestoration()
	}
	state, err := repository.ReadAt(ctx, edgeHostID, revision)
	if err != nil {
		return workqueue.Change{}, err
	}
	if state.Move == nil || *state.Move != reservation {
		return workqueue.Change{}, invalidMoveRestoration()
	}
	proof, err := repository.ReadMoveReverseDrainAt(ctx, state, task.Task, edge.Item, revision)
	if err != nil {
		return workqueue.Change{}, err
	}
	if proof.Revision == 0 {
		return workqueue.Change{}, invalidMoveRestoration()
	}
	change, err := prepareMoveAbandonmentState(state, task)
	if err != nil {
		return workqueue.Change{}, err
	}
	change.Conditions = append(change.Conditions,
		keyvalue.Condition{Key: workqueue.ItemKey(edge.Item.ID), ModRevision: edge.Revision},
		keyvalue.Condition{Key: MoveRestorationKey(task.Task.ID), ModRevision: state.Revision},
		keyvalue.Condition{Key: MoveReverseDrainKey(task.Task.ID), ModRevision: proof.Revision})
	return change, nil
}

func prepareMoveAbandonmentState(
	state State,
	task workqueue.TaskSnapshot,
) (workqueue.Change, error) {
	state.Move = nil
	raw, err := recordcodec.Encode(stateKind, state)
	if err != nil {
		return workqueue.Change{}, err
	}
	key := Key(state.HostID)
	return workqueue.Change{
		Conditions: []keyvalue.Condition{
			{Key: key, ModRevision: state.Revision},
			{Key: workqueue.TaskKey(task.Task.ID), ModRevision: task.Revision},
		},
		Mutations: []keyvalue.Mutation{{Type: keyvalue.MutationPut, Key: key, Value: raw}},
	}, nil
}
