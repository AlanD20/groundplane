package etcd

import (
	"bytes"
	"context"
	"slices"

	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/publicingress"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

// ReadGitReleaseRestorationFinishConditions proves compensation at the exact
// pending Task finish snapshot. It never releases the ingress or Environment
// hold. Staged edge cleanup remains owned by the edge finalizer.
func (ledger *ReleaseLedger) ReadGitReleaseRestorationFinishConditions(ctx context.Context,
	finished workqueue.FinishedWork, request DirectReleasePreparation,
) ([]keyvalue.Condition, error) {
	task, revision := finished.Task.Task, finished.ReadRevision
	if ledger == nil || ledger.store == nil || ctx == nil || request.GitRefresh == nil ||
		task.Action != workexecution.ActionDeploy || !task.PublicationComplete || task.FinishedAt != nil ||
		task.CollectionStartedAt != nil || task.Progress.Unsettled() != 0 ||
		finished.Task.Revision <= 0 || revision < finished.Task.Revision || len(finished.Items) != int(task.ExpectedItems) {
		return nil, invalidGitReleaseRestoration("Git compensation needs a complete native Task awaiting finish")
	}
	outcome, err := workexecution.CompletionOutcome(task)
	if err != nil || !unsuccessfulGitEdge(outcome) {
		return nil, invalidGitReleaseRestoration("Git compensation cannot finish a successful Deploy")
	}
	accepted, capture, err := ledger.ReadDirectReleaseTaskPreparation(ctx, finished.Task, revision)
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
	return ledger.readGitRestorationFinish(ctx, queue, finished, accepted, capture)
}

func matchAcceptedGitRestorationRequest(expected, accepted DirectReleasePreparation) error {
	first, _, err := EncodeDirectReleasePreparation(expected)
	if err != nil {
		return err
	}
	defer clear(first)
	second, _, err := EncodeDirectReleasePreparation(accepted)
	if err != nil {
		return err
	}
	defer clear(second)
	if accepted.GitRefresh == nil || !bytes.Equal(first, second) {
		return invalidGitReleaseRestoration("Git compensation finish differs from the accepted Deploy")
	}
	return nil
}

func (ledger *ReleaseLedger) readGitRestorationFinish(ctx context.Context, queue *workqueue.Repository,
	finished workqueue.FinishedWork, request DirectReleasePreparation, capture keyvalue.Condition,
) ([]keyvalue.Condition, error) {
	task := finished.Task.Task
	edge, err := gitRestorationFinishMember(ctx, queue, finished, workexecution.GitRefreshEdgeWorkID(task))
	if err != nil {
		return nil, err
	}
	restored, err := gitRestorationFinishMember(ctx, queue, finished, workexecution.GitReleaseRestorationWorkID(task))
	if err != nil {
		return nil, err
	}
	guards, err := ledger.readGitRestorationSettlement(ctx, queue, edge, restored, request, capture)
	if err != nil {
		return nil, err
	}
	repository := publicingress.NewRepository(ledger.store)
	refresh := request.GitRefresh
	state, err := repository.ReadAt(ctx, refresh.EdgeHostID, finished.ReadRevision)
	if err != nil {
		return nil, err
	}
	if state.GitStagedRestoration == nil {
		return guards, nil
	}
	pruneGuards, err := repository.ReadGitRefreshPruneFinishConditions(
		ctx, refresh.EdgeHostID, refresh.Reservation, finished,
	)
	if err != nil {
		return nil, err
	}
	return resourcePublicationConditions(guards, pruneGuards)
}

func (ledger *ReleaseLedger) readGitRestorationSettlement(ctx context.Context, queue *workqueue.Repository,
	edge, restored workqueue.View, request DirectReleasePreparation, capture keyvalue.Condition,
) ([]keyvalue.Condition, error) {
	task, revision := edge.Task.Task, edge.ReadRevision
	if restored.ReadRevision != revision || restored.Task.Revision != edge.Task.Revision ||
		restored.Item.Item.Phase != workexecution.Settled || restored.Item.Item.ActiveAttemptID != "" {
		return nil, invalidGitReleaseRestoration("Git compensation proof requires settled snapshots at one revision")
	}
	if err := request.MatchGitRefreshWork(task, edge.Item.Item); err != nil {
		return nil, err
	}
	edgeFailure, err := loadGitRefreshRestorationEdge(ctx, ledger, queue, edge, *request.GitRefresh)
	if err != nil {
		return nil, err
	}
	source, sourceAttempt, err := readGitReleaseRestorationAttempt(
		ctx,
		queue,
		edge.Task,
		request.Configuration.WorkItemID,
		revision,
	)
	if err != nil {
		return nil, err
	}
	if !matchesGitReleaseRestorationForward(source, sourceAttempt.Attempt, request, edgeFailure.noStart != nil) {
		return nil, invalidGitReleaseRestoration("Git compensation finish has no exact completed original Release")
	}
	forward, err := ledger.requireGitStoppedReleaseCompletion(ctx, source, sourceAttempt, request)
	if err != nil {
		return nil, err
	}
	if err := MatchGitReleaseRestorationWork(task, restored.Item.Item, request.Configuration.Placement); err != nil {
		return nil, err
	}
	restoredAttempt, err := readGitReleaseRestorationWorkAttempt(ctx, queue, restored)
	if err != nil {
		return nil, err
	}
	if !matchesSettledGitCompensation(restored.Item.Item, restoredAttempt.Attempt) {
		return nil, invalidGitReleaseRestoration("Git compensation did not record verified restored Work")
	}
	sources, err := ledger.gitRestorationFinishSources(ctx, source, sourceAttempt, request, edgeFailure)
	if err != nil {
		return nil, err
	}
	defer sources.Clear()
	input, err := ledger.GitReleaseRestorationInputCondition(ctx, restored, sources)
	if err != nil {
		return nil, err
	}
	checkpoint, boundaries, err := ledger.readGitRestorationTerminalCheckpoint(ctx, restored, restoredAttempt, sources)
	if err != nil {
		return nil, err
	}
	resources, err := ledger.gitRestorationFinishResourceConditions(ctx, restored, restoredAttempt, checkpoint, sources)
	if err != nil {
		return nil, err
	}
	environment, err := queue.RequireEnvironmentReservation(ctx, task, revision)
	if err != nil {
		return nil, err
	}
	return resourcePublicationConditions(
		sources.Release.Conditions,
		edgeFailure.conditions,
		forward,
		boundaries,
		resources,
		[]keyvalue.Condition{
			capture, input, environment,
			{Key: workqueue.TaskKey(task.ID), ModRevision: edge.Task.Revision},
			{Key: workqueue.ItemKey(edge.Item.Item.ID), ModRevision: edge.Item.Revision},
			{Key: workqueue.ItemKey(source.Item.Item.ID), ModRevision: source.Item.Revision},
			{Key: workqueue.AttemptKey(sourceAttempt.Attempt.ID), ModRevision: sourceAttempt.Revision},
			{Key: workqueue.ItemKey(restored.Item.Item.ID), ModRevision: restored.Item.Revision},
			{Key: workqueue.AttemptKey(restoredAttempt.Attempt.ID), ModRevision: restoredAttempt.Revision},
		},
	)
}

func gitRestorationFinishMember(ctx context.Context, queue *workqueue.Repository, finished workqueue.FinishedWork,
	workID string,
) (workqueue.View, error) {
	index := slices.IndexFunc(
		finished.Items,
		func(snapshot workqueue.ItemSnapshot) bool { return snapshot.Item.ID == workID },
	)
	if index < 0 {
		return workqueue.View{}, invalidGitReleaseRestoration("Git compensation Work is absent from the finished graph")
	}
	view, err := queue.ReadWork(ctx, finished.Task.Task.ID, workID, finished.ReadRevision)
	if err != nil {
		return workqueue.View{}, err
	}
	if view.ReadRevision != finished.ReadRevision || view.Task.Revision != finished.Task.Revision ||
		view.Item.Revision != finished.Items[index].Revision || view.Item.Item.Phase != workexecution.Settled ||
		view.Item.Item.ActiveAttemptID != "" {
		return workqueue.View{}, invalidGitReleaseRestoration("Git compensation Work changed before Task finish")
	}
	return view, nil
}

func (ledger *ReleaseLedger) gitRestorationFinishSources(ctx context.Context, source workqueue.View,
	attempt workqueue.AttemptSnapshot, request DirectReleasePreparation, edge gitRefreshRestorationEdge,
) (GitReleaseRestorationSources, error) {
	var empty GitReleaseRestorationSources
	release, err := ledger.LoadReleaseWorkInput(ctx, source)
	if err != nil {
		return empty, err
	}
	keep := false
	defer func() {
		if !keep {
			clear(release.Rollout.Record.CandidateArtifact)
		}
	}()
	task, hold := source.Task.Task, request.GitRefresh.Reservation
	if release.Intent.ID != request.Intent.ID || release.Intent.PriorServingReleaseID != hold.SourceReleaseID ||
		len(release.Predecessors) != 1 || release.Predecessors[0].Serving == nil ||
		release.Predecessors[0].Serving.ServingReleaseID != hold.SourceReleaseID {
		return empty, invalidGitReleaseRestoration("Git compensation has no accepted predecessor lineage")
	}
	predecessor := release.Predecessors[0]
	if !bytes.Equal(predecessor.CurrentArtifact, request.Predecessor.CurrentArtifact) ||
		!bytes.Equal(predecessor.RetainedPriorArtifact, request.Predecessor.RetainedPriorArtifact) {
		return empty, invalidGitReleaseRestoration("Git compensation predecessor differs from the accepted Deploy")
	}
	prior, err := executionplan.OpenNativeServingRuntime(
		task.Scope.EnvironmentID, task.TargetID, predecessor.CurrentArtifact, predecessor.RetainedPriorArtifact,
	)
	if err != nil {
		return empty, err
	}
	if !matchesGitRestorePredecessor(prior, hold) {
		return empty, invalidGitReleaseRestoration("Git compensation predecessor does not match the held routes")
	}
	keep = true
	return GitReleaseRestorationSources{
		Release: release, Source: attempt, EdgeFailure: edge.restored, EdgeNoStart: edge.noStart,
		PriorRuntime: prior, PriorConfiguration: release.Input.Configuration.Prior,
	}, nil
}

func matchesSettledGitCompensation(item workexecution.Item, attempt workexecution.Attempt) bool {
	if item.Result == nil || attempt.Result == nil || attempt.Outcome != workexecution.Succeeded ||
		attempt.StartedAt == nil || attempt.FinishedAt == nil || !attempt.FinishedAt.Equal(item.UpdatedAt) {
		return false
	}
	if attempt.Direction == workexecution.Forward {
		return item.Outcome == workexecution.Succeeded && item.Cleanup == workexecution.CleanupNone &&
			item.CleanupResult == nil && *item.Result == *attempt.Result
	}
	return attempt.Direction == workexecution.Recovery && unsuccessfulGitEdge(item.Outcome) &&
		item.Cleanup == workexecution.CleanupComplete && item.CleanupResult != nil && *item.CleanupResult == *attempt.Result
}
