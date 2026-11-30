package etcd

import (
	"context"
	"slices"

	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/core/release"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/publicingress"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"github.com/AlanD20/groundplane/pkg/errs"
)

// DirectReleaseGitRefresh binds the Git Release to the exact incumbent edge
// publication and the Routes held by its native Deploy Task.
type DirectReleaseGitRefresh struct {
	EdgeHostID  string                              `json:"edge_host_id"`
	Reservation publicingress.GitRefreshReservation `json:"reservation"`
}

func (request DirectReleasePreparation) validateGitRefresh() error {
	if request.GitRefresh == nil {
		return nil
	}
	refresh := request.GitRefresh
	hold := refresh.Reservation
	if request.Remote == nil || request.Remote.GitFetchTaskID == "" || request.Move != nil || request.GroupID != "" ||
		!hold.ValidForEdge(refresh.EdgeHostID) || hold.TaskID != request.Intent.OriginatingTaskID ||
		hold.EnvironmentID != request.Intent.EnvironmentID || hold.ServiceID != request.Intent.ServiceID ||
		hold.SourceHostID != request.Remote.Executor.HostID || hold.SourceReleaseID != request.Intent.PriorServingReleaseID ||
		hold.SourceReleaseID == request.Intent.ID ||
		request.Intent.OnFailure != release.OnFailureSwitchBack ||
		len(hold.Routes) != len(request.PrivateOriginRouteIDs) {
		return invalidDirectReleaseGitRefresh()
	}
	for index, route := range hold.Routes {
		if route.RouteID != request.PrivateOriginRouteIDs[index] {
			return invalidDirectReleaseGitRefresh()
		}
	}
	return nil
}

func (request DirectReleasePreparation) matchesGitRefreshTask(task workexecution.Task) bool {
	if request.GitRefresh == nil {
		return true
	}
	hold := request.GitRefresh.Reservation
	return task.Action == workexecution.ActionDeploy && task.ID == hold.TaskID && task.TargetID == hold.ServiceID &&
		task.Scope.EnvironmentID == hold.EnvironmentID && task.Scope.ProjectID == request.Intent.Workspace.ProjectID &&
		task.Scope.TenantID == request.Intent.Workspace.TenantID &&
		task.ExpectedItems == request.WorkItemCount() &&
		slices.Equal(task.After, []string{request.Remote.GitFetchTaskID})
}

// MatchGitRefreshWork checks immutable native membership after input and retry changes.
func (request DirectReleasePreparation) MatchGitRefreshWork(
	task workexecution.Task,
	item workexecution.Item,
) error {
	if request.GitRefresh == nil || request.validateGitRefresh() != nil ||
		!request.matchesGitRefreshTask(task) ||
		!matchesDirectReleaseMember(item, request.gitRefreshWorkItem(task)) {
		return invalidDirectReleaseGitRefresh()
	}
	return nil
}

func (request DirectReleasePreparation) gitRefreshWorkItem(
	task workexecution.Task,
) workexecution.Item {
	hostID := request.GitRefresh.EdgeHostID
	dependencies := make([]string, 1, 1+len(request.PrivateOriginRouteIDs))
	dependencies[0] = request.Configuration.WorkItemID
	for _, routeID := range request.PrivateOriginRouteIDs {
		dependencies = append(dependencies, DirectReleasePrivateOriginWorkID(task, routeID))
	}
	return workexecution.Item{
		ID:     workexecution.GitRefreshEdgeWorkID(task),
		TaskID: task.ID, Operation: workexecution.PublicIngress, TargetID: hostID,
		Placement: workexecution.Placement{Executor: workexecution.Agent, HostID: hostID},
		Claims: []workexecution.Claim{
			{HostID: hostID, ScopeID: hostID},
		}, Dependencies: dependencies,
		Phase: workexecution.Waiting, Wait: &workexecution.Wait{Reason: workexecution.WaitInput},
		Cleanup: workexecution.CleanupNone, CreatedAt: task.CreatedAt, UpdatedAt: task.CreatedAt, Deadline: task.Deadline,
	}
}

func invalidDirectReleaseGitRefresh() error {
	return errs.New(
		errs.KindStateConflict,
		"Git Release requires the exact reserved edge, serving Release, and Routes",
	)
}

func (request DirectReleasePreparation) MatchGitRefreshPruneWork(
	task workexecution.Task,
	item workexecution.Item,
) error {
	if request.GitRefresh == nil || request.validateGitRefresh() != nil || !request.matchesGitRefreshTask(task) ||
		!workexecution.IsGitRefreshPrune(
			task,
			item,
		) || !matchesDirectReleaseMember(item, request.gitRefreshPruneWorkItem(task)) {
		return invalidDirectReleaseGitRefresh()
	}
	return nil
}

func (request DirectReleasePreparation) gitRefreshPruneWorkItem(task workexecution.Task) workexecution.Item {
	host := request.GitRefresh.EdgeHostID
	return workexecution.Item{
		ID: workexecution.GitRefreshPruneWorkID(task), TaskID: task.ID, Operation: workexecution.PublicIngress,
		TargetID: host, Placement: workexecution.Placement{Executor: workexecution.Agent, HostID: host},
		Claims: []workexecution.Claim{{HostID: host, ScopeID: host}},
		Phase:  workexecution.Waiting, Wait: &workexecution.Wait{Reason: workexecution.WaitInput},
		Cleanup: workexecution.CleanupNone, CreatedAt: task.CreatedAt, UpdatedAt: task.CreatedAt, Deadline: task.Deadline,
	}
}

func (ledger *ReleaseLedger) gitRefreshForwardConditions(
	ctx context.Context,
	request DirectReleasePreparation,
	task workexecution.Task,
	revision int64,
) ([]keyvalue.Condition, error) {
	if request.GitRefresh == nil {
		return nil, nil
	}
	refresh := request.GitRefresh
	condition, err := publicingress.NewRepository(ledger.store).ReadGitRefreshSourceCondition(
		ctx, refresh.EdgeHostID, refresh.Reservation, revision,
	)
	if err != nil {
		return nil, err
	}
	queue, err := workqueue.NewRepository(ledger.store)
	if err != nil {
		return nil, err
	}
	environment, err := queue.RequireEnvironmentReservation(ctx, task, revision)
	if err != nil {
		return nil, err
	}
	return []keyvalue.Condition{condition, environment}, nil
}

func (ledger *ReleaseLedger) GitRefreshBeforeEffectsConditions(ctx context.Context, request DirectReleasePreparation,
	task workexecution.Task, revision int64,
) ([]keyvalue.Condition, error) {
	if request.GitRefresh == nil || !request.matchesGitRefreshTask(task) {
		return nil, invalidDirectReleaseGitRefresh()
	}
	return ledger.gitRefreshForwardConditions(ctx, request, task, revision)
}

func (ledger *ReleaseLedger) PrepareRestoredGitRefreshFinish(ctx context.Context, finished workqueue.FinishedWork,
	request DirectReleasePreparation, proof []keyvalue.Condition,
) (workqueue.Change, error) {
	if request.GitRefresh == nil || request.validateGitRefresh() != nil ||
		!request.matchesGitRefreshTask(finished.Task.Task) {
		return workqueue.Change{}, invalidDirectReleaseGitRefresh()
	}
	refresh := request.GitRefresh
	return publicingress.NewRepository(ledger.store).PrepareGitRefreshRestoredFinish(ctx, refresh.EdgeHostID,
		refresh.Reservation, finished, proof)
}

// PrepareAbandonUnstartedGitRefresh joins hold release to the native Task's
// failed finish only when durable Work history shows neither effect started.
func (ledger *ReleaseLedger) PrepareAbandonUnstartedGitRefresh(
	ctx context.Context,
	finished workqueue.FinishedWork,
	request DirectReleasePreparation,
) (workqueue.Change, bool, error) {
	task := finished.Task.Task
	if request.GitRefresh == nil || request.validateGitRefresh() != nil ||
		!request.matchesGitRefreshTask(task) {
		return workqueue.Change{}, false, invalidDirectReleaseGitRefresh()
	}
	refresh := request.GitRefresh
	return publicingress.NewRepository(ledger.store).
		PrepareGitRefreshAbandonment(ctx, refresh.EdgeHostID,
			refresh.Reservation, finished, request.Configuration.WorkItemID, workexecution.GitRefreshEdgeWorkID(task))
}
