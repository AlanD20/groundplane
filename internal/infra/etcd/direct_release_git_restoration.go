package etcd

import (
	"bytes"
	"context"
	"encoding/hex"

	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/ingressexecution"
	"github.com/AlanD20/groundplane/internal/common/releaseexecution"
	"github.com/AlanD20/groundplane/internal/common/taskmaterialization"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/publicingress"
	"github.com/AlanD20/groundplane/internal/infra/etcd/releases"
	"github.com/AlanD20/groundplane/internal/infra/etcd/runtimeconfiguration"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"github.com/AlanD20/groundplane/internal/infra/serviceruntimerecord"
	"github.com/AlanD20/groundplane/pkg/errs"
)

// GitReleaseRestorationSources describes one exact compensation source. It
// grants no execution. The caller must retain all comparisons when preparing
// native restoration and revalidate them before authorizing effects.
type GitReleaseRestorationSources struct {
	Release            ReleaseWorkSources
	Source             workqueue.AttemptSnapshot
	EdgeFailure        workqueue.AttemptSnapshot
	EdgeNoStart        *releaseexecution.GitRestorationNoStart
	PriorRuntime       executionplan.NativeServingRuntime
	PriorConfiguration *runtimeconfiguration.Reference
	RestoreFiles       []taskmaterialization.Record
	Conditions         []keyvalue.Condition
}

func (sources *GitReleaseRestorationSources) Clear() {
	clear(sources.Release.Rollout.Record.CandidateArtifact)
}

// LoadGitReleaseRestorationSources requires an exact held source with a native
// no-Start receipt or an exact restored edge report. An unknown or applied
// edge needs its own reconciliation before restoring the remote Service.
func (ledger *ReleaseLedger) LoadGitReleaseRestorationSources(
	ctx context.Context, edge workqueue.View,
) (GitReleaseRestorationSources, error) {
	var empty GitReleaseRestorationSources
	task := edge.Task.Task
	if ledger == nil || ledger.store == nil || ctx == nil ||
		task.Action != workexecution.ActionDeploy || !task.PublicationComplete ||
		task.FinishedAt != nil || task.CollectionStartedAt != nil ||
		edge.Task.Revision <= 0 || edge.Item.Revision <= 0 ||
		edge.ReadRevision < edge.Task.Revision || edge.ReadRevision < edge.Item.Revision {
		return empty, invalidGitReleaseRestoration("Git restoration requires the retained native Deploy and edge Work")
	}
	request, capture, err := ledger.ReadDirectReleaseTaskPreparation(ctx, edge.Task, edge.ReadRevision)
	if err != nil {
		return empty, err
	}
	if err := request.MatchGitRefreshWork(task, edge.Item.Item); err != nil {
		return empty, err
	}
	queue, err := workqueue.NewRepository(ledger.store)
	if err != nil {
		return empty, err
	}
	failure, err := loadGitRefreshRestorationEdge(ctx, ledger, queue, edge, *request.GitRefresh)
	if err != nil {
		return empty, err
	}
	source, attempt, err := readGitReleaseRestorationAttempt(
		ctx, queue, edge.Task, request.Configuration.WorkItemID, edge.ReadRevision,
	)
	if err != nil {
		return empty, err
	}
	if !matchesGitReleaseRestorationForward(source, attempt.Attempt, request, failure.noStart != nil) ||
		(failure.noStart == nil && failure.restored.Attempt.StartedAt.Before(*attempt.Attempt.FinishedAt)) {
		return empty, invalidGitReleaseRestoration("Git restoration requires the exact earlier completed Release")
	}
	forward, err := ledger.requireGitStoppedReleaseCompletion(ctx, source, attempt, request)
	if err != nil {
		return empty, err
	}
	release, err := ledger.LoadReleaseWorkInput(ctx, source)
	if err != nil {
		return empty, err
	}
	result := GitReleaseRestorationSources{
		Release: release, Source: attempt, EdgeFailure: failure.restored, EdgeNoStart: failure.noStart,
	}
	ready := false
	defer func() {
		if !ready {
			result.Clear()
		}
	}()
	current, prior, guards, err := ledger.loadGitReleaseRestorationRuntime(ctx, source, attempt, request, release)
	if err != nil {
		return empty, err
	}
	priorConfiguration, restoreFiles, configGuard, err := ledger.loadGitReleaseRestorationFiles(
		ctx, release.Input.Configuration, current.Revision, edge.ReadRevision,
	)
	if err != nil {
		return empty, err
	}
	environment, err := queue.RequireEnvironmentReservation(ctx, task, edge.ReadRevision)
	if err != nil {
		return empty, err
	}
	result.PriorRuntime, result.PriorConfiguration, result.RestoreFiles = prior, priorConfiguration, restoreFiles
	result.Conditions, err = resourcePublicationConditions(
		release.Conditions,
		guards,
		failure.conditions,
		forward,
		[]keyvalue.Condition{
			capture, environment, configGuard,
			{Key: workqueue.TaskKey(task.ID), ModRevision: edge.Task.Revision},
			{Key: workqueue.ItemKey(edge.Item.Item.ID), ModRevision: edge.Item.Revision},
			{Key: workqueue.ItemKey(source.Item.Item.ID), ModRevision: source.Item.Revision},
			{Key: workqueue.AttemptKey(attempt.Attempt.ID), ModRevision: attempt.Revision},
		},
	)
	if err != nil {
		return empty, err
	}
	ready = true
	return result, nil
}

func matchesGitRefreshRestoredAttempt(
	item workexecution.Item,
	attempt workexecution.Attempt,
	source ingressexecution.Receipt,
	manifest ingressexecution.PrivateEdgeObservation,
) bool {
	if !unsuccessfulGitEdge(item.Outcome) || item.Result == nil || attempt.Result == nil ||
		attempt.StartedAt == nil || attempt.FinishedAt == nil || !attempt.FinishedAt.Equal(item.UpdatedAt) {
		return false
	}
	evidence, err := ingressexecution.ResultReference(attempt, ingressexecution.Report{
		Result: ingressexecution.Restored, Receipt: &source, PrivateEdge: &manifest,
	})
	if err != nil || evidence != *attempt.Result {
		return false
	}
	switch attempt.Direction {
	case workexecution.Forward:
		return attempt.Outcome == item.Outcome && item.Cleanup == workexecution.CleanupNone &&
			*item.Result == evidence
	case workexecution.Recovery:
		return attempt.Outcome == workexecution.Succeeded && item.Cleanup == workexecution.CleanupComplete &&
			item.CleanupResult != nil && *item.CleanupResult == evidence
	default:
		return false
	}
}

func readGitReleaseRestorationAttempt(ctx context.Context, queue *workqueue.Repository, task workqueue.TaskSnapshot,
	workID string, revision int64,
) (workqueue.View, workqueue.AttemptSnapshot, error) {
	var noView workqueue.View
	var noAttempt workqueue.AttemptSnapshot
	work, err := queue.ReadWork(ctx, task.Task.ID, workID, revision)
	if err != nil {
		return noView, noAttempt, err
	}
	if work.ReadRevision != revision || work.Task.Revision != task.Revision {
		return noView, noAttempt, invalidGitReleaseRestoration(
			"Git restoration requires settled Work at the same revision",
		)
	}
	attempt, err := readGitReleaseRestorationWorkAttempt(ctx, queue, work)
	if err != nil {
		return noView, noAttempt, err
	}
	return work, attempt, nil
}

func readGitReleaseRestorationWorkAttempt(
	ctx context.Context, queue *workqueue.Repository, work workqueue.View,
) (workqueue.AttemptSnapshot, error) {
	var noAttempt workqueue.AttemptSnapshot
	item := work.Item.Item
	if item.Phase != workexecution.Settled || item.Input == nil || item.AttemptNumber == 0 ||
		item.ActiveAttemptID != "" {
		return noAttempt, invalidGitReleaseRestoration("Git restoration requires settled Work")
	}
	taskID := work.Task.Task.ID
	attemptView, attempt, err := queue.ReadAttempt(ctx, taskID, item.ID, item.AttemptNumber, work.ReadRevision)
	if err != nil {
		return noAttempt, err
	}
	receipt := attempt.Attempt
	if attemptView.Task.Revision != work.Task.Revision || attemptView.Item.Revision != work.Item.Revision ||
		attemptView.ReadRevision != work.ReadRevision || attempt.Revision != work.Item.Revision ||
		receipt.TaskID != taskID || receipt.WorkItemID != item.ID || receipt.Number != item.AttemptNumber ||
		receipt.Input != *item.Input || receipt.Executor.Executor != workexecution.Agent ||
		receipt.Executor.HostID != item.Placement.HostID {
		return noAttempt, invalidGitReleaseRestoration("Git restoration Work has no exact terminal attempt")
	}
	return attempt, nil
}

func matchesGitReleaseRestorationForward(
	source workqueue.View,
	attempt workexecution.Attempt,
	request DirectReleasePreparation,
	edgeNoStart bool,
) bool {
	item := source.Item.Item
	acceptedOutcome := item.Outcome == workexecution.Succeeded ||
		edgeNoStart && source.Task.Task.GitRefreshCutover == nil &&
			workexecution.StoppedGitReleaseOutcome(source.Task.Task, item)
	return request.Remote != nil && item.Operation == workexecution.Release &&
		item.TargetID == request.Intent.ServiceID && item.Placement == request.Configuration.Placement && acceptedOutcome &&
		item.Cleanup == workexecution.CleanupNone && item.CleanupResult == nil && item.Result != nil &&
		attempt.Direction == workexecution.Forward && attempt.Executor == request.Remote.Executor &&
		attempt.Outcome == item.Outcome && attempt.StartedAt != nil && attempt.FinishedAt != nil &&
		attempt.FinishedAt.Equal(item.UpdatedAt) && attempt.Result != nil && *attempt.Result == *item.Result
}

func (ledger *ReleaseLedger) loadGitReleaseRestorationRuntime(ctx context.Context, source workqueue.View,
	attempt workqueue.AttemptSnapshot, request DirectReleasePreparation, release ReleaseWorkSources,
) (keyvalue.Versioned[serviceruntimerecord.Record], executionplan.NativeServingRuntime, []keyvalue.Condition, error) {
	var empty keyvalue.Versioned[serviceruntimerecord.Record]
	var noRuntime executionplan.NativeServingRuntime
	task, hold := source.Task.Task, request.GitRefresh.Reservation
	if release.Intent.ID != request.Intent.ID || release.Intent.PriorServingReleaseID != hold.SourceReleaseID ||
		len(release.Predecessors) != 1 || release.Predecessors[0].Serving == nil ||
		release.Predecessors[0].Serving.ServingReleaseID != hold.SourceReleaseID {
		return empty, noRuntime, nil, invalidGitReleaseRestoration(
			"Git Release has no exact captured serving predecessor",
		)
	}
	predecessor := release.Predecessors[0]
	if !bytes.Equal(predecessor.CurrentArtifact, request.Predecessor.CurrentArtifact) ||
		!bytes.Equal(predecessor.RetainedPriorArtifact, request.Predecessor.RetainedPriorArtifact) {
		return empty, noRuntime, nil, invalidGitReleaseRestoration(
			"published restoration runtime differs from the accepted predecessor",
		)
	}
	prior, err := executionplan.OpenNativeServingRuntime(
		task.Scope.EnvironmentID, task.TargetID, predecessor.CurrentArtifact, predecessor.RetainedPriorArtifact,
	)
	if err != nil {
		return empty, noRuntime, nil, err
	}
	if !matchesGitRestorePredecessor(prior, hold) {
		return empty, noRuntime, nil, invalidGitReleaseRestoration(
			"captured predecessor differs from the original edge bindings",
		)
	}
	runtimes, err := ledger.LoadAcknowledgedServiceRuntimesAtRevision(
		ctx, task.Scope.EnvironmentID, []string{task.TargetID}, source.ReadRevision,
	)
	if err != nil {
		return empty, noRuntime, nil, err
	}
	current := runtimes[0]
	checkpoint := current.Record.Source
	receipt := attempt.Attempt
	if current.Revision != attempt.Revision || current.Record.Runtime.ReleaseID != release.Intent.ID ||
		current.Record.Configuration == nil || *current.Record.Configuration != release.Input.Configuration.Current ||
		checkpoint.TaskID != receipt.TaskID || checkpoint.WorkItemID != receipt.WorkItemID || checkpoint.AttemptID != receipt.ID ||
		checkpoint.Executor != receipt.Executor || checkpoint.Input != receipt.Input || checkpoint.Checkpoint.Evidence != *receipt.Result ||
		!checkpoint.AcknowledgedAt.Equal(*receipt.FinishedAt) {
		return empty, noRuntime, nil, invalidGitReleaseRestoration(
			"acknowledged runtime differs from the successful Git Release",
		)
	}
	serving, err := ledger.ResolveServing(ctx, task.Scope.EnvironmentID, task.TargetID, source.ReadRevision)
	if err != nil {
		return empty, noRuntime, nil, err
	}
	if serving.ProjectionRevision != current.Revision || serving.Projection.ServingReleaseID != release.Intent.ID ||
		serving.Projection.CurrentSuccessfulReleaseID != release.Intent.ID {
		return empty, noRuntime, nil, invalidGitReleaseRestoration("a different Release now owns the Service")
	}
	return current, prior, []keyvalue.Condition{
		{Key: serviceruntimerecord.Key(task.TargetID), ModRevision: current.Revision},
		{Key: releases.ReleaseProjectionKey(task.TargetID), ModRevision: serving.ProjectionRevision},
	}, nil
}

func matchesGitRestorePredecessor(
	prior executionplan.NativeServingRuntime,
	hold publicingress.GitRefreshReservation,
) bool {
	if prior.ReleaseID != hold.SourceReleaseID || prior.Proxy == nil {
		return false
	}
	digest := hex.EncodeToString(prior.Proxy.GetProxyConfigSha256())
	for _, route := range hold.Routes {
		if route.Binding.Origin.ProxyDigest != digest {
			return false
		}
	}
	return true
}

func invalidGitReleaseRestoration(message string) error {
	return errs.New(errs.KindStateConflict, message)
}
