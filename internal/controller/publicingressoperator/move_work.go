package publicingressoperator

import (
	"context"
	"time"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/ingressexecution"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

// PrepareMoveCutoverInput joins the staged publication and its Work input.
// Dependency guards prevent an origin or destination result from being
// replaced between checking the graph and publishing the edge Work.
func (work *Work) PrepareMoveCutoverInput(ctx context.Context, view workqueue.View, at time.Time,
) (workqueue.Change, error) {
	task, item := view.Task.Task, view.Item.Item
	if work.movePromotion == nil || view.ReadRevision <= 0 || !matchesMoveEdge(task, item) ||
		!task.PublicationComplete || task.Stop != nil ||
		task.FinishedAt != nil || item.ForwardRevoked || item.Input != nil || item.Phase != workexecution.Waiting ||
		item.Wait == nil || item.Wait.Reason != workexecution.WaitInput ||
		!at.Before(task.Deadline) ||
		!at.Before(item.Deadline) {
		return workqueue.Change{}, conflict("Move cutover requires its waiting edge Work")
	}
	state, err := work.operator.ingress.Read(ctx, item.TargetID)
	if err != nil {
		return workqueue.Change{}, err
	}
	if !matchesMoveReservation(task, state) || state.Revision > view.ReadRevision {
		return workqueue.Change{}, conflict("Move cutover has no captured edge reservation")
	}
	dependencies := make([]workqueue.ItemSnapshot, 0, len(item.Dependencies))
	for _, id := range item.Dependencies {
		dependency, err := work.queue.ReadWork(ctx, task.ID, id, view.ReadRevision)
		if err != nil {
			return workqueue.Change{}, err
		}
		dependencies = append(dependencies, dependency.Item)
	}
	conditions, err := workqueue.DependencyConditions(item, dependencies)
	if err != nil {
		return workqueue.Change{}, err
	}
	if !moveEdgeHasDestination(task, state.Move.DestinationHostID, dependencies) {
		return workqueue.Change{}, conflict(
			"Move cutover has no successful destination Release and private-origin Work",
		)
	}
	publication, pending, err := work.operator.ingress.PrepareMoveCutover(ctx, item.TargetID, task.ID)
	if err != nil {
		return workqueue.Change{}, err
	}
	keep := false
	defer func() {
		if !keep {
			keyvalue.ClearMutationValues(pending.Mutations)
		}
	}()
	state.Pending = &publication
	input, err := edgeWorkReference(task, item.ID, state.PendingPlan())
	if err != nil {
		return workqueue.Change{}, err
	}
	ready, err := workqueue.PrepareInput(view.Task, view.Item, input, at)
	if err != nil {
		return workqueue.Change{}, err
	}
	change, err := workqueue.JoinChanges(ready, pending, stateGuard(state), workqueue.Change{Conditions: conditions})
	if err != nil {
		keyvalue.ClearMutationValues(ready.Mutations)
		return workqueue.Change{}, err
	}
	keep = true
	return change, nil
}

func moveEdgeHasDestination(task workexecution.Task, destination string, dependencies []workqueue.ItemSnapshot) bool {
	releases, origins := 0, 0
	for _, dependency := range dependencies {
		item := dependency.Item
		if item.Placement != (workexecution.Placement{Executor: workexecution.Agent, HostID: destination}) {
			continue
		}
		switch item.Operation {
		case workexecution.Release:
			if item.TargetID == task.TargetID {
				releases++
			}
		case workexecution.PrivateOrigin:
			if item.TargetID == destination {
				origins++
			}
		}
	}
	return releases == 1 && origins > 0
}

func moveEdgeInputID(task workexecution.Task, workID string) string {
	return ids.DeriveAt(ids.KindPlan, task.CreatedAt, workID, string(workexecution.PublicIngress))
}

func edgeWorkReference(
	task workexecution.Task,
	workID string,
	plan ingressexecution.Plan,
) (workexecution.Input, error) {
	if task.Action != workexecution.ActionMove {
		return planReference(plan, task.CreatedAt)
	}
	digest, err := plan.SHA256()
	if err != nil {
		return workexecution.Input{}, err
	}
	return workexecution.Input{ID: moveEdgeInputID(task, workID), SHA256: digest}, nil
}

func (work *Work) stopWaitingMoveEdge(ctx context.Context, task workqueue.TaskSnapshot, item workqueue.ItemSnapshot,
	at time.Time,
) (workqueue.Change, error) {
	view, err := work.queue.ReadWork(ctx, task.Task.ID, item.Item.ID, 0)
	if err != nil {
		return workqueue.Change{}, err
	}
	if view.Task.Revision != task.Revision || view.Item.Revision != item.Revision {
		return workqueue.Change{}, conflict("Move edge Work changed before stopping")
	}
	state, err := work.operator.ingress.Read(ctx, item.Item.TargetID)
	if err != nil {
		return workqueue.Change{}, err
	}
	if state.Pending != nil && state.Pending.TaskID == task.Task.ID {
		return workqueue.Change{}, conflict("waiting Move edge Work still owns a staged publication")
	}
	change, err := workqueue.PrepareInputSettlement(view, at)
	if err != nil {
		return workqueue.Change{}, err
	}
	change.Conditions = append(change.Conditions, stateGuard(state).Conditions...)
	return change, nil
}
