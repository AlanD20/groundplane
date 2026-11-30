package publicingressoperator

import (
	"context"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/ingressexecution"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/privateorigin"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

func (owner *GitRefreshInputs) readGitRefreshDependencies(ctx context.Context, view workqueue.View,
	preparation etcd.DirectReleasePreparation,
) ([]keyvalue.Versioned[privateorigin.Plan], []keyvalue.Condition, error) {
	task := view.Task.Task
	if len(view.Item.Item.Dependencies) != 1+len(preparation.PrivateOriginRouteIDs) {
		return nil, nil, conflict("Git edge Work has incomplete dependencies")
	}
	dependencies := make([]workqueue.ItemSnapshot, 0, len(view.Item.Item.Dependencies))
	for _, id := range view.Item.Item.Dependencies {
		dependency, err := owner.queue.ReadWork(ctx, task.ID, id, view.ReadRevision)
		if err != nil {
			return nil, nil, err
		}
		if dependency.ReadRevision != view.ReadRevision || dependency.Task.Revision != view.Task.Revision ||
			dependency.Item.Item.Result == nil {
			return nil, nil, conflict("Git edge Work requires its exact settled dependencies")
		}
		dependencies = append(dependencies, dependency.Item)
	}
	conditions, err := workqueue.DependencyConditions(view.Item.Item, dependencies)
	if err != nil {
		return nil, nil, err
	}
	rolloutGuard, err := owner.verifyGitRefreshRelease(ctx, view, preparation, dependencies[0])
	if err != nil {
		return nil, nil, err
	}
	conditions = append(conditions, rolloutGuard)
	plans := make([]keyvalue.Versioned[privateorigin.Plan], 0, len(preparation.PrivateOriginRouteIDs))
	for index, dependency := range dependencies[1:] {
		item := dependency.Item
		if item.TargetName != preparation.PrivateOriginRouteIDs[index] ||
			preparation.MatchPrivateOriginWork(task, item) != nil {
			return nil, nil, conflict("Git edge Work has an unexpected private origin dependency")
		}
		plan, guards, err := owner.readGitRefreshOrigin(ctx, view, preparation, dependency)
		if err != nil {
			return nil, nil, err
		}
		plans = append(plans, plan)
		conditions = append(conditions, guards...)
	}
	return plans, conditions, nil
}

func (owner *GitRefreshInputs) verifyGitRefreshRelease(ctx context.Context, view workqueue.View,
	preparation etcd.DirectReleasePreparation, release workqueue.ItemSnapshot,
) (keyvalue.Condition, error) {
	task, item := view.Task.Task, release.Item
	if item.ID != preparation.Configuration.WorkItemID || item.Operation != workexecution.Release ||
		item.TargetID != task.TargetID || item.Placement != preparation.Configuration.Placement || item.Result == nil {
		return keyvalue.Condition{}, conflict("Git edge Work has an unexpected Release dependency")
	}
	releaseView := workqueue.View{
		Task: view.Task, Item: release, ReadRevision: view.ReadRevision,
	}
	rollout, found, err := owner.ledger.ReadServiceRollout(ctx, releaseView)
	if err != nil {
		return keyvalue.Condition{}, err
	}
	if !found {
		return keyvalue.Condition{}, conflict("Git edge Work has no sealed Release rollout")
	}
	defer clear(rollout.Record.CandidateArtifact)
	if err := preparation.Matches(task, item, rollout.Record); err != nil {
		return keyvalue.Condition{}, err
	}
	return etcd.ServiceRolloutPublicationCondition(releaseView, rollout, preparation.Rollout)
}

func (owner *GitRefreshInputs) readGitRefreshOrigin(ctx context.Context, view workqueue.View,
	preparation etcd.DirectReleasePreparation, origin workqueue.ItemSnapshot,
) (keyvalue.Versioned[privateorigin.Plan], []keyvalue.Condition, error) {
	var empty keyvalue.Versioned[privateorigin.Plan]
	task, item := view.Task.Task, origin.Item
	plan, err := privateorigin.ReadWorkPlan(ctx, owner.store, item.ID, view.ReadRevision)
	if err != nil {
		return empty, nil, err
	}
	captured := plan.Record.Capture
	hold := preparation.GitRefresh.Reservation
	if plan.Revision <= 0 || plan.ReadRevision != view.ReadRevision ||
		plan.Record.Executor != preparation.Remote.Executor ||
		plan.Record.ProcessGeneration != preparation.Remote.ProcessGeneration ||
		captured.TaskID != task.ID || captured.HostID != hold.SourceHostID ||
		captured.EnvironmentID != hold.EnvironmentID || captured.ServiceID != hold.ServiceID ||
		captured.ReleaseID != preparation.Intent.ID {
		return empty, nil, conflict("Git edge Work has no exact private origin plan")
	}
	attemptView, attempt, err := owner.queue.ReadAttempt(
		ctx, task.ID, item.ID, item.AttemptNumber, view.ReadRevision,
	)
	if err != nil {
		return empty, nil, err
	}
	if attemptView.ReadRevision != view.ReadRevision || attemptView.Item.Revision != origin.Revision ||
		attemptView.Task.Revision != view.Task.Revision || attempt.Revision <= 0 ||
		!exactGitRefreshOriginResult(task, item, plan.Record, attempt.Attempt) {
		return empty, nil, conflict("Git edge Work has no exact successful private origin result")
	}
	return plan, append(privateorigin.PlanGuard(plan).Conditions, keyvalue.Condition{
		Key: workqueue.AttemptKey(attempt.Attempt.ID), ModRevision: attempt.Revision,
	}), nil
}

func exactGitRefreshOriginResult(task workexecution.Task, item workexecution.Item, plan privateorigin.Plan,
	attempt workexecution.Attempt,
) bool {
	if plan.WorkItemID != item.ID || item.Input == nil || item.Result == nil || attempt.Result == nil ||
		attempt.StartedAt == nil || attempt.FinishedAt == nil || attempt.Outcome != workexecution.Succeeded ||
		attempt.TaskID != task.ID || attempt.WorkItemID != item.ID || attempt.Number != item.AttemptNumber ||
		attempt.Executor != plan.Executor || attempt.Input != *item.Input ||
		plan.Capture.PreviousRuntimeID == "" {
		return false
	}
	digest, err := plan.Capture.SHA256()
	if err != nil || *item.Input != (workexecution.Input{
		ID: ids.DeriveAt(ids.KindPlan, task.CreatedAt, item.ID, string(workexecution.PrivateOrigin)), SHA256: digest,
	}) {
		return false
	}
	observed, err := plan.Capture.Manifest.Observation()
	if err != nil {
		return false
	}
	evidence, err := ingressexecution.PrivateOriginResultReference(attempt, ingressexecution.PrivateOriginReport{
		Result: ingressexecution.Applied, Observation: &observed, RuntimeID: plan.Capture.PreviousRuntimeID,
	})
	return err == nil && *attempt.Result == evidence && *item.Result == evidence
}
