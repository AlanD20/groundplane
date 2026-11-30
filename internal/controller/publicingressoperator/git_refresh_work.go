package publicingressoperator

import (
	"context"
	"slices"
	"time"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/ingressexecution"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	storage "github.com/AlanD20/groundplane/internal/infra/etcd/publicingress"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

func matchesGitRefreshEdge(task workexecution.Task, item workexecution.Item) bool {
	return task.Action == workexecution.ActionDeploy && task.ExpectedItems > 1 && task.Scope.TenantID != "" &&
		task.Scope.EnvironmentID != "" && ids.Validate(ids.KindService, task.TargetID) == nil &&
		ids.Validate(ids.KindHost, item.TargetID) == nil &&
		item.ID == workexecution.GitRefreshEdgeWorkID(task) &&
		item.TaskID == task.ID && item.Operation == workexecution.PublicIngress &&
		item.Placement == (workexecution.Placement{Executor: workexecution.Agent, HostID: item.TargetID}) &&
		slices.Equal(item.Claims, []workexecution.Claim{{HostID: item.TargetID, ScopeID: item.TargetID}}) &&
		len(item.Dependencies) > 1
}

func (work *Work) readGitRefreshPreparation(ctx context.Context, view workqueue.View) (
	etcd.DirectReleasePreparation, keyvalue.Condition, error,
) {
	if work.gitRefresh == nil || view.Item.Revision <= 0 || view.Item.Revision > view.ReadRevision ||
		!matchesGitRefreshEdge(view.Task.Task, view.Item.Item) {
		return etcd.DirectReleasePreparation{}, keyvalue.Condition{}, conflict(
			"Git edge Work has no prepared Deploy authority",
		)
	}
	request, guard, err := work.gitRefresh.ledger.ReadDirectReleaseTaskPreparation(ctx, view.Task, view.ReadRevision)
	if err != nil {
		return etcd.DirectReleasePreparation{}, keyvalue.Condition{}, err
	}
	if err := request.MatchGitRefreshWork(view.Task.Task, view.Item.Item); err != nil {
		return etcd.DirectReleasePreparation{}, keyvalue.Condition{}, err
	}
	return request, guard, nil
}

// readGitRefreshEdge uses only durable Work and held publication ownership.
// Recovery must be able to use it after desired state or Agent authority changed.
func (work *Work) readGitRefreshEdge(ctx context.Context, view workqueue.View) (
	etcd.DirectReleasePreparation, keyvalue.Condition, storage.State, error,
) {
	request, guard, err := work.readGitRefreshPreparation(ctx, view)
	if err != nil {
		return request, guard, storage.State{}, err
	}
	state, err := work.gitRefresh.edge.ReadAt(ctx, request.GitRefresh.EdgeHostID, view.ReadRevision)
	if err != nil {
		return request, guard, storage.State{}, err
	}
	if state.GitRefresh == nil || !state.GitRefresh.Equal(request.GitRefresh.Reservation) {
		return request, guard, storage.State{}, conflict("Git edge Work lost its exact held publication")
	}
	return request, guard, state, nil
}

func (work *Work) capturedAt(ctx context.Context, view workqueue.View) (storage.State, ingressexecution.Plan, error) {
	task, item := view.Task.Task, view.Item.Item
	if task.Action != workexecution.ActionDeploy {
		return work.captured(ctx, task, item)
	}
	if !matchesHost(task, item) {
		return storage.State{}, ingressexecution.Plan{}, conflict("Git edge has a different Work input")
	}
	_, _, state, err := work.readGitRefreshEdge(ctx, view)
	if err != nil {
		return storage.State{}, ingressexecution.Plan{}, err
	}
	if state.Pending == nil || state.Pending.TaskID != task.ID {
		return storage.State{}, ingressexecution.Plan{}, conflict("Git edge publication is no longer pending")
	}
	plan := state.PendingPlan()
	reference, err := edgeWorkReference(task, item.ID, plan)
	if err != nil || reference != *item.Input || reference.SHA256 != state.Pending.ReviewToken {
		return storage.State{}, ingressexecution.Plan{}, conflict("Git edge plan differs from its captured Work input")
	}
	return state, plan, nil
}

func (work *Work) authorizeAt(ctx context.Context, view workqueue.View, expected storage.State) (
	storage.State, workqueue.Change, error,
) {
	task, item := view.Task.Task, view.Item.Item
	if task.Action != workexecution.ActionDeploy {
		return work.operator.ingress.PrepareAuthorize(ctx, item.TargetID, task.ID)
	}
	request, guard, state, err := work.readGitRefreshEdge(ctx, view)
	if err != nil {
		return storage.State{}, workqueue.Change{}, err
	}
	if state.Revision != expected.Revision || state.Pending == nil || state.Pending.Authorized ||
		state.Pending.TaskID != task.ID || state.Pending.PrivateEdge == nil || state.Active == nil ||
		task.Stop != nil || task.FinishedAt != nil || item.ForwardRevoked {
		return storage.State{}, workqueue.Change{}, conflict("Git edge Work cannot start its captured publication")
	}
	candidate := ingressexecution.Receipt{
		RuntimeID: state.Active.RuntimeID, Revision: state.Pending.Revision, Digest: state.Pending.Digest,
	}
	owner := work.gitRefresh
	origins, dependencies, err := owner.readGitRefreshDependencies(ctx, view, request)
	if err != nil {
		return storage.State{}, workqueue.Change{}, err
	}
	reviewed, authority, err := owner.capture(ctx, view, request, state, candidate, origins)
	if err != nil {
		return storage.State{}, workqueue.Change{}, err
	}
	if !gitRefreshGuardsAt(authority, view.ReadRevision) ||
		!matchesGitRefreshOrigins(request.GitRefresh.Reservation, candidate, reviewed, origins) ||
		!sameGitRefreshUpdate(*state.Pending.PrivateEdge, reviewed) {
		return storage.State{}, workqueue.Change{}, conflict("Git edge Work lost the reviewed Start authority")
	}
	next := state
	next.Pending = state.Pending.Clone()
	next.Pending.Authorized = true
	change, err := owner.edge.PrepareReplace(
		ctx,
		state,
		next,
		slices.Concat(dependencies, authority, []keyvalue.Condition{guard}),
	)
	return next, change, err
}

func sameGitRefreshUpdate(before, after ingressexecution.PrivateEdgeUpdate) bool {
	return before.PreviousGeneration == after.PreviousGeneration && before.PreviousDigest == after.PreviousDigest &&
		before.Manifest.Generation == after.Manifest.Generation && slices.Equal(before.Manifest.Publications, after.Manifest.Publications)
}

func (work *Work) stopWaitingGitRefresh(
	ctx context.Context,
	view workqueue.View,
	at time.Time,
) (workqueue.Change, error) {
	_, guard, state, err := work.readGitRefreshEdge(ctx, view)
	if err != nil {
		return workqueue.Change{}, err
	}
	if state.Pending != nil {
		return workqueue.Change{}, conflict("waiting Git edge Work has staged publication effects")
	}
	change, err := workqueue.PrepareInputSettlement(view, at)
	change.Conditions = append(change.Conditions, guard)
	change.Conditions = append(change.Conditions, stateGuard(state).Conditions...)
	return change, err
}

func (work *Work) gitRefreshView(ctx context.Context, task workqueue.TaskSnapshot, item workqueue.ItemSnapshot,
) (workqueue.View, error) {
	view, err := work.queue.ReadWork(ctx, task.Task.ID, item.Item.ID, 0)
	if err != nil {
		return workqueue.View{}, err
	}
	if view.Task.Revision != task.Revision || view.Item.Revision != item.Revision {
		return workqueue.View{}, conflict("Git edge Work changed before execution ownership was compared")
	}
	return view, nil
}

func (work *Work) readUnstartedPublication(
	ctx context.Context,
	task workqueue.TaskSnapshot,
	item workqueue.ItemSnapshot,
) (storage.State, error) {
	if task.Task.Action != workexecution.ActionDeploy {
		state, _, err := work.captured(ctx, task.Task, item.Item)
		return state, err
	}
	view, err := work.gitRefreshView(ctx, task, item)
	if err != nil {
		return storage.State{}, err
	}
	state, _, err := work.capturedAt(ctx, view)
	return state, err
}

func (work *Work) cancelPublication(ctx context.Context, task workexecution.Task, item workexecution.Item,
	state storage.State,
) (workqueue.Change, error) {
	if task.Action != workexecution.ActionDeploy {
		return work.operator.ingress.PrepareCancel(ctx, item.TargetID, task.ID)
	}
	if state.Pending == nil || state.Pending.TaskID != task.ID || state.Pending.Authorized {
		return workqueue.Change{}, conflict("Git edge cancellation requires an ungranted publication")
	}
	next := state
	next.Pending, next.LastFailedTaskID = nil, task.ID
	return work.gitRefresh.edge.PrepareReplace(ctx, state, next, nil)
}
