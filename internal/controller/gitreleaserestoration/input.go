package gitreleaserestoration

import (
	"context"
	"time"

	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

// Prepare advances the accepted compensation after both the Release and edge
// Work settle. It leaves the compensation waiting if either can still run.
func (service *Service) Prepare(ctx context.Context, taskID, workID string) error {
	view, err := service.queue.ReadWork(ctx, taskID, workID, 0)
	if err != nil {
		return err
	}
	task, item := view.Task.Task, view.Item.Item
	if !task.PublicationComplete || task.FinishedAt != nil || task.CollectionStartedAt != nil ||
		item.Phase != workexecution.Waiting || item.Wait == nil || item.Wait.Reason != workexecution.WaitInput ||
		item.Input != nil || item.ForwardRevoked {
		return nil
	}
	request, preparation, err := service.ledger.ReadDirectReleaseTaskPreparation(ctx, view.Task, view.ReadRevision)
	if err != nil {
		return err
	}
	if request.GitRefresh == nil {
		return conflict("Git restoration requires a captured ingress deployment")
	}
	if err := etcd.MatchGitReleaseRestorationWork(task, item, request.Configuration.Placement); err != nil {
		return err
	}
	release, edge, err := service.readPredecessors(ctx, view, request)
	if err != nil {
		return err
	}
	if release.Item.Phase != workexecution.Settled || edge.Item.Phase != workexecution.Settled {
		return nil
	}
	change, err := service.prepareSettledPredecessors(ctx, view, request, preparation, release, edge, time.Now().UTC())
	if err != nil || len(change.Mutations) == 0 {
		return err
	}
	defer keyvalue.ClearMutationValues(change.Mutations)
	result, err := service.queue.Commit(ctx, change)
	keyvalue.ClearValues(result.FailureReads)
	return err
}

func (service *Service) readPredecessors(
	ctx context.Context,
	view workqueue.View,
	request etcd.DirectReleasePreparation,
) (workqueue.ItemSnapshot, workqueue.ItemSnapshot, error) {
	var empty workqueue.ItemSnapshot
	task := view.Task.Task
	release, err := service.queue.ReadWork(ctx, task.ID, request.Configuration.WorkItemID, view.ReadRevision)
	if err != nil {
		return empty, empty, err
	}
	edge, err := service.queue.ReadWork(ctx, task.ID, workexecution.GitRefreshEdgeWorkID(task), view.ReadRevision)
	if err != nil {
		return empty, empty, err
	}
	if release.ReadRevision != view.ReadRevision || edge.ReadRevision != view.ReadRevision ||
		release.Task.Revision != view.Task.Revision || edge.Task.Revision != view.Task.Revision ||
		release.Item.Item.Operation != workexecution.Release || release.Item.Item.TargetID != task.TargetID ||
		release.Item.Item.Placement != request.Configuration.Placement || request.MatchGitRefreshWork(task, edge.Item.Item) != nil {
		return empty, empty, conflict("Git restoration prerequisites differ from the captured deployment")
	}
	return release.Item, edge.Item, nil
}

func (service *Service) prepareSettledPredecessors(
	ctx context.Context,
	view workqueue.View,
	request etcd.DirectReleasePreparation,
	preparation keyvalue.Condition,
	release, edge workqueue.ItemSnapshot,
	at time.Time,
) (workqueue.Change, error) {
	task := view.Task.Task
	guards := []keyvalue.Condition{preparation,
		{Key: workqueue.ItemKey(release.Item.ID), ModRevision: release.Revision},
		{Key: workqueue.ItemKey(edge.Item.ID), ModRevision: edge.Revision},
	}
	if task.Stop == nil && release.Item.Outcome == workexecution.Succeeded &&
		edge.Item.Outcome == workexecution.Succeeded {
		return service.queue.PrepareGitReleaseRestorationWaiver(ctx, view, workexecution.Succeeded,
			"The replacement Release and ingress cutover succeeded", guards, at)
	}
	if release.Item.AttemptNumber == 0 && edge.Item.AttemptNumber == 0 && edge.Item.Input == nil &&
		release.Item.Outcome != workexecution.Succeeded && edge.Item.Outcome != workexecution.Succeeded {
		source, err := service.ledger.GitRefreshBeforeEffectsConditions(ctx, request, task, view.ReadRevision)
		if err != nil {
			return workqueue.Change{}, err
		}
		outcome := workexecution.Succeeded
		if task.Stop != nil {
			outcome = task.Stop.Outcome
		}
		return service.queue.PrepareGitReleaseRestorationWaiver(ctx, view, outcome,
			"The Release and ingress cutover never started", append(guards, source...), at)
	}
	if release.Item.Outcome != workexecution.Succeeded && edge.Item.Outcome != workexecution.Succeeded {
		edgeView := workqueue.View{Task: view.Task, Item: edge, ReadRevision: view.ReadRevision}
		proof, restored, err := service.ledger.ReadGitForwardRecoveryConditions(ctx, edgeView)
		if err != nil {
			return workqueue.Change{}, err
		}
		if restored {
			outcome := workexecution.Succeeded
			if task.Stop != nil {
				outcome = task.Stop.Outcome
			}
			return service.queue.PrepareGitReleaseRestorationWaiver(ctx, view, outcome,
				"The original Release and ingress remain serving", append(guards, proof...), at)
		}
	}
	return service.PrepareInput(ctx, view, at)
}
