package etcd

import (
	"context"

	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

// GitRefreshPrunePredecessorConditions verifies the settled application and
// edge Work while the exact prune child still owns the Task. It permits a
// separate cleanup grant only when restoration has independently settled.
func (ledger *ReleaseLedger) GitRefreshPrunePredecessorConditions(ctx context.Context, prune workqueue.View,
	request DirectReleasePreparation, restoration workqueue.View,
) ([]keyvalue.Condition, error) {
	task, revision := prune.Task.Task, prune.ReadRevision
	if !task.PublicationComplete || task.FinishedAt != nil || task.CollectionStartedAt != nil ||
		restoration.ReadRevision != revision || restoration.Task.Revision != prune.Task.Revision ||
		restoration.Item.Item.Phase != workexecution.Settled || restoration.Item.Item.Result == nil ||
		restoration.Item.Item.ActiveAttemptID != "" || request.MatchGitRefreshPruneWork(task, prune.Item.Item) != nil ||
		MatchGitReleaseRestorationWork(task, restoration.Item.Item, request.Configuration.Placement) != nil {
		return nil, invalidGitReleaseRestoration("Git edge cleanup requires its exact settled application compensation")
	}
	accepted, capture, err := ledger.ReadDirectReleaseTaskPreparation(ctx, prune.Task, revision)
	if err != nil {
		return nil, err
	}
	if err := matchAcceptedGitRestorationRequest(request, accepted); err != nil {
		return nil, err
	}
	queue, err := workqueue.NewRepository(ledger.store)
	if err != nil {
		return nil, err
	}
	edge, err := queue.ReadWork(ctx, task.ID, workexecution.GitRefreshEdgeWorkID(task), revision)
	if err != nil {
		return nil, err
	}
	if edge.ReadRevision != revision || edge.Task.Revision != prune.Task.Revision ||
		edge.Item.Item.Phase != workexecution.Settled || request.MatchGitRefreshWork(task, edge.Item.Item) != nil {
		return nil, invalidGitReleaseRestoration("Git edge cleanup has no settled original cutover Work")
	}
	if restoration.Item.Item.Input != nil {
		return ledger.readGitRestorationSettlement(ctx, queue, edge, restoration, accepted, capture)
	}
	return ledger.gitRefreshPruneWithoutCompensation(ctx, queue, edge, restoration, accepted, capture)
}

func (ledger *ReleaseLedger) gitRefreshPruneWithoutCompensation(ctx context.Context, queue *workqueue.Repository,
	edge, restoration workqueue.View, request DirectReleasePreparation, capture keyvalue.Condition,
) ([]keyvalue.Condition, error) {
	task, revision := edge.Task.Task, edge.ReadRevision
	waiver, err := queue.ReadInputSettlement(ctx, restoration)
	if err != nil {
		return nil, err
	}
	if waiver == nil || waiver.Authority == nil || *waiver.Authority != task.Intent ||
		restoration.Item.Item.AttemptNumber != 0 {
		return nil, invalidGitReleaseRestoration("Git edge cleanup requires the captured compensation waiver")
	}
	waiverKey := workqueue.InputSettlementKey(restoration.Item.Item.ID)
	waiverRead, err := ledger.store.GetMany(ctx, keyvalue.GetManyRequest{Keys: []string{waiverKey}, Revision: revision})
	if err != nil {
		return nil, err
	}
	if waiverRead == nil || waiverRead.ReadRevision != revision || len(waiverRead.Values) != 1 {
		return nil, invalidGitReleaseRestoration("Git edge cleanup has no durable compensation waiver")
	}
	defer keyvalue.ClearValues(waiverRead.Values)
	entry := waiverRead.Values[0]
	if entry == nil || entry.Key != waiverKey || entry.ModRevision != restoration.Item.Revision {
		return nil, invalidGitReleaseRestoration("Git compensation waiver changed after its Work settled")
	}
	forward, err := queue.ReadWork(ctx, task.ID, request.Configuration.WorkItemID, revision)
	if err != nil {
		return nil, err
	}
	item := forward.Item.Item
	if forward.Task.Revision != edge.Task.Revision || forward.ReadRevision != revision ||
		item.Phase != workexecution.Settled || item.Operation != workexecution.Release ||
		item.TargetID != task.TargetID || item.Placement != request.Configuration.Placement {
		return nil, invalidGitReleaseRestoration("Git edge cleanup forward Work differs from the accepted Release")
	}
	guards := []keyvalue.Condition{
		capture,
		{Key: workqueue.TaskKey(task.ID), ModRevision: edge.Task.Revision},
		{Key: workqueue.ItemKey(edge.Item.Item.ID), ModRevision: edge.Item.Revision},
		{Key: workqueue.ItemKey(restoration.Item.Item.ID), ModRevision: restoration.Item.Revision},
		{Key: waiverKey, ModRevision: entry.ModRevision},
		{Key: workqueue.ItemKey(item.ID), ModRevision: forward.Item.Revision},
	}
	if task.Stop == nil && item.Outcome == workexecution.Succeeded &&
		edge.Item.Item.Outcome == workexecution.Succeeded {
		return guards, nil
	}
	if item.AttemptNumber == 0 && edge.Item.Item.AttemptNumber == 0 && edge.Item.Item.Input == nil &&
		item.Outcome != workexecution.Succeeded && edge.Item.Item.Outcome != workexecution.Succeeded {
		proof, err := ledger.GitRefreshBeforeEffectsConditions(ctx, request, task, revision)
		return append(guards, proof...), err
	}
	proof, restored, err := ledger.ReadGitForwardRecoveryConditions(ctx, edge)
	if err != nil {
		return nil, err
	}
	if !restored {
		return nil, invalidGitReleaseRestoration("Git edge cleanup is waiting for verified workload recovery")
	}
	return append(guards, proof...), nil
}
