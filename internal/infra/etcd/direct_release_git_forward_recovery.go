package etcd

import (
	"bytes"
	"context"

	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/publicingress"
	"github.com/AlanD20/groundplane/internal/infra/etcd/releases"
	"github.com/AlanD20/groundplane/internal/infra/etcd/runtimeconfiguration"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"github.com/AlanD20/groundplane/internal/infra/serviceruntimerecord"
)

// ReadGitForwardRecoveryConditions proves a failed native Release left its
// original predecessor serving and never handed the Git refresh to the edge.
// It grants no effects. A caller releasing the hold must use every returned
// comparison at the same revision as its new edge and Task state.
func (ledger *ReleaseLedger) ReadGitForwardRecoveryConditions(
	ctx context.Context, edge workqueue.View,
) ([]keyvalue.Condition, bool, error) {
	if ledger == nil || ledger.store == nil || ctx == nil || edge.ReadRevision <= 0 ||
		edge.Task.Revision <= 0 || edge.Item.Revision <= 0 {
		return nil, false, invalidGitReleaseRestoration("Git forward recovery requires a retained edge Work snapshot")
	}
	task := edge.Task.Task
	if !task.PublicationComplete || task.CollectionStartedAt != nil || task.Outcome == workexecution.Succeeded {
		return nil, false, nil
	}
	request, capture, err := ledger.ReadDirectReleaseTaskPreparation(ctx, edge.Task, edge.ReadRevision)
	if err != nil {
		return nil, false, err
	}
	if err := request.MatchGitRefreshWork(task, edge.Item.Item); err != nil {
		return nil, false, err
	}
	queue, err := workqueue.NewRepository(ledger.store)
	if err != nil {
		return nil, false, err
	}
	edgeWork, err := queue.ReadWork(ctx, task.ID, edge.Item.Item.ID, edge.ReadRevision)
	if err != nil {
		return nil, false, err
	}
	item := edgeWork.Item.Item
	if edgeWork.Task.Revision != edge.Task.Revision || edgeWork.Item.Revision != edge.Item.Revision ||
		request.MatchGitRefreshWork(edgeWork.Task.Task, item) != nil {
		return nil, false, invalidGitReleaseRestoration("Git edge Work was read at a different Task revision")
	}
	if item.AttemptNumber != 0 || item.ActiveAttemptID != "" || item.Input != nil ||
		item.Cleanup != workexecution.CleanupNone || item.CleanupResult != nil {
		return nil, false, nil
	}
	source, err := queue.ReadWork(ctx, task.ID, request.Configuration.WorkItemID, edge.ReadRevision)
	if err != nil {
		return nil, false, err
	}
	if !gitFailedOutcome(source.Item.Item.Outcome) || source.Item.Item.Phase != workexecution.Settled ||
		source.Item.Item.AttemptNumber == 0 {
		return nil, false, nil
	}
	source, attempt, err := readGitReleaseRestorationAttempt(
		ctx, queue, edge.Task, source.Item.Item.ID, edge.ReadRevision,
	)
	if err != nil {
		return nil, false, err
	}
	_, completed, err := ledger.readGitStoppedReleaseCompletion(ctx, source, attempt, request)
	if err != nil || completed {
		return nil, false, err
	}
	refresh := *request.GitRefresh
	state, err := publicingress.NewRepository(ledger.store).ReadAt(ctx, refresh.EdgeHostID, edge.ReadRevision)
	if err != nil {
		return nil, false, err
	}
	hold := refresh.Reservation
	if state.GitRefresh == nil || !state.GitRefresh.Equal(hold) || !hold.MatchesSource(state) ||
		state.GitStagedRestoration != nil || state.LastFailedTaskID == task.ID {
		return nil, false, nil
	}
	sources, err := ledger.LoadReleaseWorkInput(ctx, source)
	if err != nil {
		return nil, false, err
	}
	defer clear(sources.Rollout.Record.CandidateArtifact)
	settlement, err := ledger.readGitForwardSettlement(ctx, queue, source, attempt, request)
	if err != nil {
		return nil, false, err
	}
	predecessor, err := ledger.gitForwardPredecessorConditions(
		ctx, source, request, sources, settlement.projectionRevision,
	)
	if err != nil {
		return nil, false, err
	}
	reservation, err := queue.RequireEnvironmentReservation(ctx, task, edge.ReadRevision)
	if err != nil {
		return nil, false, err
	}
	guards, err := resourcePublicationConditions(
		sources.Conditions,
		predecessor,
		settlement.conditions,
		[]keyvalue.Condition{
			capture, reservation,
			{Key: workqueue.TaskKey(task.ID), ModRevision: edge.Task.Revision},
			{Key: workqueue.ItemKey(item.ID), ModRevision: edgeWork.Item.Revision},
			{Key: workqueue.ItemKey(source.Item.Item.ID), ModRevision: source.Item.Revision},
			{Key: workqueue.AttemptKey(attempt.Attempt.ID), ModRevision: attempt.Revision},
			{Key: publicingress.Key(refresh.EdgeHostID), ModRevision: state.Revision},
		},
	)
	return guards, err == nil, err
}

func (ledger *ReleaseLedger) gitForwardPredecessorConditions(
	ctx context.Context, view workqueue.View, request DirectReleasePreparation, sources ReleaseWorkSources,
	projectedAt int64,
) ([]keyvalue.Condition, error) {
	const message = "Git forward recovery no longer has its exact captured serving predecessor"
	intent, hold := sources.Intent, request.GitRefresh.Reservation
	if intent.ID != request.Intent.ID || intent.PriorServingReleaseID != hold.SourceReleaseID ||
		len(sources.Predecessors) != 1 {
		return nil, invalidGitReleaseRestoration(message)
	}
	predecessor := sources.Predecessors[0]
	if predecessor.Serving == nil || predecessor.ServiceID != hold.ServiceID ||
		predecessor.RuntimeRevision != request.Predecessor.RuntimeRevision ||
		predecessor.ProjectionRevision != request.Predecessor.ProjectionRevision ||
		predecessor.Serving.ServingReleaseID != hold.SourceReleaseID ||
		!bytes.Equal(predecessor.CurrentArtifact, request.Predecessor.CurrentArtifact) ||
		!bytes.Equal(predecessor.RetainedPriorArtifact, request.Predecessor.RetainedPriorArtifact) {
		return nil, invalidGitReleaseRestoration(message)
	}
	prior, err := executionplan.OpenNativeServingRuntime(
		hold.EnvironmentID, hold.ServiceID, predecessor.CurrentArtifact, predecessor.RetainedPriorArtifact,
	)
	if err != nil || !matchesGitRestorePredecessor(prior, hold) {
		return nil, invalidGitReleaseRestoration(message)
	}
	runtimes, err := ledger.LoadAcknowledgedServiceRuntimesAtRevision(
		ctx, hold.EnvironmentID, []string{hold.ServiceID}, view.ReadRevision,
	)
	if err != nil {
		return nil, err
	}
	runtime := runtimes[0]
	if runtime.Revision != predecessor.RuntimeRevision || runtime.Record.Runtime.ReleaseID != hold.SourceReleaseID ||
		runtime.Record.Source.Executor.HostID != hold.SourceHostID ||
		runtime.Record.Runtime.Target != string(predecessor.Serving.Target) ||
		!bytes.Equal(runtime.Record.Runtime.CurrentArtifact, predecessor.CurrentArtifact) ||
		!bytes.Equal(runtime.Record.Runtime.RetainedPriorArtifact, predecessor.RetainedPriorArtifact) {
		return nil, invalidGitReleaseRestoration(message)
	}
	serving, err := ledger.ResolveServing(ctx, hold.EnvironmentID, hold.ServiceID, view.ReadRevision)
	if err != nil {
		return nil, err
	}
	if serving.ProjectionRevision != projectedAt || serving.Projection.ServingReleaseID != hold.SourceReleaseID ||
		serving.Projection.CurrentSuccessfulReleaseID != intent.PriorSuccessfulReleaseID ||
		serving.Projection.ServingSlot != sources.Rollout.Record.Render.PriorSlot ||
		serving.Projection.ActiveOperationID != "" {
		return nil, invalidGitReleaseRestoration(message)
	}
	config := sources.Input.Configuration
	key := runtimeconfiguration.HeadKey(hold.EnvironmentID)
	read, err := ledger.store.GetMany(ctx, keyvalue.GetManyRequest{Keys: []string{key}, Revision: view.ReadRevision})
	if err != nil {
		return nil, err
	}
	if read == nil || read.ReadRevision != view.ReadRevision || len(read.Values) != 1 {
		return nil, invalidGitReleaseRestoration(message)
	}
	defer keyvalue.ClearValues(read.Values)
	if !matchesGitReleaseFileHead(read.Values[0], key, config.Prior, config.PriorRevision) {
		return nil, invalidGitReleaseRestoration(message)
	}
	return []keyvalue.Condition{
		{Key: key, ModRevision: config.PriorRevision},
		{Key: serviceruntimerecord.Key(hold.ServiceID), ModRevision: runtime.Revision},
		{Key: releases.ReleaseProjectionKey(hold.ServiceID), ModRevision: serving.ProjectionRevision},
	}, nil
}
