package releaseoperation

import (
	"context"
	"time"

	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/controller/privateorigin"
	"github.com/AlanD20/groundplane/internal/controller/publicingress"
	"github.com/AlanD20/groundplane/internal/controller/publicingressoperator"
	"github.com/AlanD20/groundplane/internal/controller/servicelifecycle"
	"github.com/AlanD20/groundplane/internal/controller/workdispatch"
	"github.com/AlanD20/groundplane/internal/infra/etcd"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"github.com/AlanD20/groundplane/pkg/errs"
)

// MoveInputs prepares the captured origin, edge, and source retirement Work.
// It never discovers a new Host, Route, or Service after Task acceptance.
type MoveInputs struct {
	queue   *workqueue.Repository
	ledger  *etcd.ReleaseLedger
	ingress *publicingress.Service
	edge    *publicingressoperator.Work
	origins *privateorigin.Work
	source  privateorigin.MoveSource
	cleanup *servicelifecycle.MoveCleanup
}

func NewMoveInputs(
	queue *workqueue.Repository,
	ledger *etcd.ReleaseLedger,
	ingress *publicingress.Service,
	edge *publicingressoperator.Work,
	origins *privateorigin.Work,
	source privateorigin.MoveSource,
	cleanup *servicelifecycle.MoveCleanup,
) (*MoveInputs, error) {
	if queue == nil || ledger == nil || ingress == nil || edge == nil || origins == nil ||
		source == nil ||
		cleanup == nil {
		return nil, errs.New(
			errs.KindInternal,
			"Move input preparation requires all captured execution owners",
		)
	}
	return &MoveInputs{queue: queue, ledger: ledger, ingress: ingress, edge: edge,
		origins: origins, source: source, cleanup: cleanup}, nil
}

func (owner *MoveInputs) Registrations() []workdispatch.InputRegistration {
	return []workdispatch.InputRegistration{
		{Action: workexecution.ActionMove, Operation: workexecution.PrivateOrigin, Owner: owner},
		{Action: workexecution.ActionMove, Operation: workexecution.PublicIngress, Owner: owner},
		{Action: workexecution.ActionMove, Operation: workexecution.ServiceLifecycle, Owner: owner},
	}
}

func (owner *MoveInputs) Prepare(ctx context.Context, taskID, workID string) error {
	view, err := owner.queue.ReadWork(ctx, taskID, workID, 0)
	if err != nil {
		return err
	}
	task, item := view.Task.Task, view.Item.Item
	at := time.Now().UTC()
	if workexecution.IsMoveDiscard(task, item) {
		change, err := owner.prepareDestinationDiscard(ctx, view, at)
		if err != nil || len(change.Mutations) == 0 {
			return err
		}
		return owner.commitPreparedInput(ctx, change)
	}
	if workexecution.IsMoveRetirement(task, item) {
		edge, err := owner.queue.ReadWork(
			ctx,
			task.ID,
			task.MoveCutover.WorkItemID,
			view.ReadRevision,
		)
		if err != nil {
			return err
		}
		if edge.Item.Item.Phase == workexecution.Settled &&
			edge.Item.Item.Outcome == workexecution.Failed {
			change, err := owner.ledger.PrepareMoveSourceRetirementWaiver(ctx, view, at)
			if kind, _ := errs.KindOf(err); kind == errs.KindResourceInUse {
				return nil
			}
			if err != nil || len(change.Mutations) == 0 {
				return err
			}
			return owner.commitPreparedInput(ctx, change)
		}
	}
	if task.Action != workexecution.ActionMove || !task.PublicationComplete || task.Stop != nil ||
		task.FinishedAt != nil || item.ForwardRevoked || item.Phase != workexecution.Waiting ||
		item.Wait == nil || item.Wait.Reason != workexecution.WaitInput || item.Input != nil ||
		!at.Before(task.Deadline) || !at.Before(item.Deadline) {
		return errs.New(errs.KindStateConflict, "Move Work is no longer waiting for input")
	}
	capture, guard, err := owner.ledger.ReadDirectReleaseTaskPreparation(
		ctx,
		view.Task,
		view.ReadRevision,
	)
	if err != nil {
		return err
	}
	if capture.Move == nil {
		return errs.New(errs.KindStateConflict, "Accepted Move has no captured edge authority")
	}
	hold, err := owner.queue.RequireEnvironmentReservation(ctx, task, view.ReadRevision)
	if err != nil {
		return err
	}
	dependencies := make([]workqueue.ItemSnapshot, 0, len(item.Dependencies))
	for _, id := range item.Dependencies {
		dependency, err := owner.queue.ReadWork(ctx, task.ID, id, view.ReadRevision)
		if err != nil {
			return err
		}
		dependencies = append(dependencies, dependency.Item)
	}
	conditions, err := workqueue.DependencyConditions(item, dependencies)
	if err != nil {
		return err
	}
	prepared, err := owner.prepare(ctx, view, capture, at)
	if err != nil || len(prepared.Mutations) == 0 {
		return err
	}
	conditions = append(conditions, guard, hold,
		keyvalue.Condition{Key: workqueue.TaskKey(task.ID), ModRevision: view.Task.Revision},
		keyvalue.Condition{Key: workqueue.ItemKey(item.ID), ModRevision: view.Item.Revision})
	return owner.commitPreparedInput(ctx, prepared, workqueue.Change{Conditions: conditions})
}

func (owner *MoveInputs) commitPreparedInput(
	ctx context.Context,
	prepared workqueue.Change,
	guards ...workqueue.Change,
) error {
	defer keyvalue.ClearMutationValues(prepared.Mutations)
	result, err := owner.queue.Commit(ctx, append(guards, prepared)...)
	keyvalue.ClearValues(result.FailureReads)
	return err
}

func (owner *MoveInputs) prepareDestinationDiscard(
	ctx context.Context,
	view workqueue.View,
	at time.Time,
) (workqueue.Change, error) {
	task := view.Task.Task
	grant := task.MoveCutover
	if grant == nil {
		change, err := owner.cleanup.PrepareDiscardInput(ctx, view, at)
		if kind, _ := errs.KindOf(err); kind == errs.KindResourceInUse {
			return workqueue.Change{}, nil
		}
		return change, err
	}
	edge, err := owner.queue.ReadWork(ctx, task.ID, grant.WorkItemID, view.ReadRevision)
	if err != nil {
		return workqueue.Change{}, err
	}
	if edge.Item.Item.Phase != workexecution.Settled {
		return workqueue.Change{}, nil
	}
	change, err := owner.cleanup.PrepareDiscardInput(ctx, view, at)
	if kind, _ := errs.KindOf(err); kind != errs.KindResourceInUse ||
		edge.Item.Item.Outcome != workexecution.Failed {
		return change, err
	}
	_, change, err = owner.ingress.PrepareMoveReverseDrain(
		ctx,
		view.Task,
		edge.Item,
		view.ReadRevision,
	)
	return change, err
}

func (owner *MoveInputs) prepare(
	ctx context.Context,
	view workqueue.View,
	capture etcd.DirectReleasePreparation,
	at time.Time,
) (workqueue.Change, error) {
	task, item := view.Task.Task, view.Item.Item
	edgeHostID := capture.Move.EdgeHostID
	if item.Operation == workexecution.PrivateOrigin {
		if err := capture.MatchPrivateOriginWork(task, item); err != nil {
			return workqueue.Change{}, err
		}
		return owner.origins.PrepareMoveOriginInput(ctx, edgeHostID, view, owner.source, at)
	}
	if err := capture.MatchMoveWork(task, item); err != nil {
		return workqueue.Change{}, err
	}
	switch item.Operation {
	case workexecution.PublicIngress:
		return owner.edge.PrepareMoveCutoverInput(ctx, view, at)
	case workexecution.ServiceLifecycle:
		prepared, err := owner.cleanup.PrepareInput(ctx, edgeHostID, view, at)
		if kind, _ := errs.KindOf(err); kind != errs.KindResourceInUse {
			return prepared, err
		}
		// Publish the observation first. The next pass reads the durable proof
		// at the same revision as the retained source and promoted destination.
		_, drained, err := owner.ingress.PrepareMoveDrain(ctx, edgeHostID, task.ID)
		return drained, err
	default:
		return workqueue.Change{}, errs.New(
			errs.KindStateConflict,
			"Operation has no Move input owner",
		)
	}
}
