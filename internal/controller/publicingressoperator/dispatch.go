package publicingressoperator

import (
	"context"
	"time"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/ingressexecution"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/controller/workdispatch"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	storage "github.com/AlanD20/groundplane/internal/infra/etcd/publicingress"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

func (work *Work) Admit(
	ctx context.Context, request workqueue.Assignment, at time.Time,
) (workdispatch.Decision, error) {
	task, item := request.Task.Task, request.Item.Item
	if workexecution.IsGitRefreshPrune(task, item) {
		return work.admitGitPrune(ctx, request, at)
	}
	if request.DecisionOnly || !matchesHost(task, item) ||
		task.Action == workexecution.ActionMove && work.movePromotion == nil ||
		request.Executor.Record.Identity.HostID != item.TargetID ||
		request.Executor.Record.Identity.Executor != workexecution.Agent {
		return workdispatch.Decision{}, conflict("public ingress cannot use this Host assignment")
	}
	view := workqueue.View{
		Task:         request.Task,
		Item:         request.Item,
		ReadRevision: request.ReadRevision,
	}
	state, plan, err := work.capturedAt(ctx, view)
	if err != nil {
		return workdispatch.Decision{}, err
	}
	if request.Direction == workexecution.Recovery {
		if !at.Before(item.Deadline) {
			change, err := workqueue.PrepareCleanupRetryExpiry(request.Task, request.Item, at)
			return workdispatch.Decision{
				Disposition: workdispatch.NeedsAttention,
				Change:      change,
			}, err
		}
		if !state.Pending.Authorized {
			return workdispatch.Decision{}, conflict(
				"public ingress recovery has no prior authorized effect",
			)
		}
	} else if request.Direction != workexecution.Forward || state.Pending.Authorized {
		return workdispatch.Decision{}, conflict("public ingress requires recovery after a granted activation")
	} else if task.Stop != nil || item.ForwardRevoked || !at.Before(item.Deadline) {
		change, err := work.cancelUnstarted(ctx, request.Task, request.Item, at)
		return workdispatch.Decision{Disposition: workdispatch.Settle, Change: change}, err
	} else {
		reviewed, admission, err := work.prepareForwardDispatch(ctx, view, state, plan, request.Executor.Record.Identity)
		defer keyvalue.ClearMutationValues(admission.Mutations)
		if err != nil {
			kind, _ := errs.KindOf(err)
			if kind != errs.KindStateConflict && kind != errs.KindValidationFailed {
				return workdispatch.Decision{}, err
			}
			change, stopErr := work.cancelUnstarted(ctx, request.Task, request.Item, at)
			return workdispatch.Decision{Disposition: workdispatch.Settle, Change: change}, stopErr
		}
		if reviewed.Revision != state.Revision {
			return workdispatch.Decision{}, conflict("public ingress changed before Agent assignment")
		}
		// Dispatch checks the same source authority without committing the
		// irreversible grant, which belongs to the native Agent Start CAS.
		return workdispatch.Decision{
			Disposition: workdispatch.Dispatch, Deadline: item.Deadline,
			Change: workqueue.Change{Conditions: admission.Conditions},
		}, nil
	}
	return workdispatch.Decision{
		Disposition: workdispatch.Dispatch, Deadline: item.Deadline, Change: stateGuard(state),
	}, nil
}

func (work *Work) Stop(
	ctx context.Context, task workqueue.TaskSnapshot, item workqueue.ItemSnapshot, at time.Time,
) (workqueue.Change, error) {
	if matchesGitRefreshEdge(task.Task, item.Item) && task.Task.Stop != nil {
		view, err := work.gitRefreshView(ctx, task, item)
		if err != nil {
			return workqueue.Change{}, err
		}
		if item.Item.Input == nil {
			return work.stopWaitingGitRefresh(ctx, view, at)
		}
		if _, _, err := work.capturedAt(ctx, view); err != nil {
			return workqueue.Change{}, err
		}
	}
	if matchesMoveEdge(task.Task, item.Item) && item.Item.Input == nil && task.Task.Stop != nil {
		return work.stopWaitingMoveEdge(ctx, task, item, at)
	}
	if task.Task.Stop == nil || !matchesHost(task.Task, item.Item) {
		return workqueue.Change{}, conflict("public ingress work has no matching stop request")
	}
	if item.Item.AttemptNumber == 0 && item.Item.ActiveAttemptID == "" {
		return work.cancelUnstarted(ctx, task, item, at)
	}
	return workqueue.PrepareRevocation(task, item, task.Task.Stop.Outcome, at)
}

func (work *Work) cancelUnstarted(
	ctx context.Context, task workqueue.TaskSnapshot, item workqueue.ItemSnapshot, at time.Time,
) (workqueue.Change, error) {
	state, err := work.readUnstartedPublication(ctx, task, item)
	if err != nil {
		return workqueue.Change{}, err
	}
	outcome := workexecution.Failed
	if task.Task.Stop != nil {
		outcome = task.Task.Stop.Outcome
	} else if item.Item.ForwardRevoked {
		outcome = workexecution.Superseded
	}
	settlement, err := workqueue.PrepareUnstartedSettlement(task, item, workexecution.Completion{
		Outcome: outcome, Evidence: *item.Item.Input, EffectsSettled: true,
	}, at)
	if err != nil {
		return workqueue.Change{}, err
	}
	cancel, err := work.cancelPublication(ctx, task.Task, item.Item, state)
	if err != nil {
		keyvalue.ClearMutationValues(settlement.Mutations)
		return workqueue.Change{}, err
	}
	joined, err := workqueue.JoinChanges(settlement, cancel)
	if err != nil {
		keyvalue.ClearMutationValues(settlement.Mutations)
		keyvalue.ClearMutationValues(cancel.Mutations)
	}
	return joined, err
}

func (work *Work) AuthorizeAgentStart(
	ctx context.Context,
	view workqueue.ResumeView,
) (workqueue.Change, error) {
	if workexecution.IsGitRefreshPrune(view.Work.Task.Task, view.Work.Item.Item) {
		change, _, err := work.AuthorizeAgentStartWithPruneCompletion(ctx, view)
		return change, err
	}
	if !view.CurrentExecutor || !view.ActiveAttempt || view.Attempt.Attempt.StartedAt != nil ||
		workexecution.ValidateDelivery(view.Work.Item.Item, view.Attempt.Attempt) != nil {
		return workqueue.Change{}, conflict("public ingress work has no fresh Agent assignment")
	}
	task := view.Work.Task.Task
	if task.Action == workexecution.ActionMove && work.movePromotion == nil {
		return workqueue.Change{}, conflict("Move edge Start has no configured serving authority")
	}
	state, plan, err := work.capturedAt(ctx, view.Work)
	if err != nil {
		return workqueue.Change{}, err
	}
	if view.Attempt.Attempt.Direction == workexecution.Recovery {
		if !state.Pending.Authorized {
			return workqueue.Change{}, conflict(
				"public ingress recovery has no prior authorized effect",
			)
		}
		return stateGuard(state), nil
	}
	if state.Pending.Authorized {
		return workqueue.Change{}, conflict("public ingress already has an authorized effect")
	}
	if plan.Remote != nil {
		return work.authorizeRemoteIngressStart(ctx, view, state, plan)
	}
	reviewed, change, err := work.authorizeAt(ctx, view.Work, state)
	if err != nil {
		return workqueue.Change{}, err
	}
	if reviewed.Revision != state.Revision {
		keyvalue.ClearMutationValues(change.Mutations)
		return workqueue.Change{}, conflict("public ingress changed before Agent start")
	}
	return change, nil
}

func (work *Work) LoadWorkAssignment(
	ctx context.Context, view workqueue.ResumeView,
) (*agentpb.PublicIngressAssignment, error) {
	attempt, item := view.Attempt.Attempt, view.Work.Item.Item
	if !view.CurrentExecutor || !view.ActiveAttempt ||
		workexecution.ValidateDelivery(item, attempt) != nil {
		return nil, conflict("public ingress work has no retained Agent assignment")
	}
	if workexecution.IsGitRefreshPrune(view.Work.Task.Task, item) {
		if work.gitPrune == nil {
			return nil, conflict("Git edge prune has no configured Work owner")
		}
		plan, _, err := work.gitPrune.ReadGitRefreshPrunePlan(ctx, view.Work)
		if err != nil {
			return nil, err
		}
		return ingressexecution.EncodeRestoredPrivateEdgePruneAssignment(attempt, plan)
	}
	_, plan, err := work.capturedAt(ctx, view.Work)
	if err != nil {
		return nil, err
	}
	return ingressexecution.EncodeAssignment(attempt, plan)
}

func (work *Work) captured(
	ctx context.Context, task workexecution.Task, item workexecution.Item,
) (storage.State, ingressexecution.Plan, error) {
	if !matchesHost(task, item) {
		return storage.State{}, ingressexecution.Plan{}, conflict(
			"public ingress operation has a different Host or input",
		)
	}
	state, err := work.operator.ingress.Read(ctx, item.TargetID)
	if err != nil {
		return storage.State{}, ingressexecution.Plan{}, err
	}
	if state.Pending == nil || state.Pending.TaskID != task.ID {
		return storage.State{}, ingressexecution.Plan{}, conflict(
			"public ingress publication is no longer pending",
		)
	}
	if task.Action == workexecution.ActionMove && !matchesMoveReservation(task, state) {
		return storage.State{}, ingressexecution.Plan{}, conflict(
			"Move does not own this reserved ingress publication",
		)
	}
	plan := state.PendingPlan()
	ref, err := edgeWorkReference(task, item.ID, plan)
	if err != nil {
		return storage.State{}, ingressexecution.Plan{}, err
	}
	if ref != *item.Input {
		return storage.State{}, ingressexecution.Plan{}, conflict(
			"public ingress plan changed since Task preparation",
		)
	}
	return state, plan, nil
}

func matchesHost(task workexecution.Task, item workexecution.Item) bool {
	if item.Input == nil || item.Operation != workexecution.PublicIngress || item.TaskID != task.ID ||
		item.Placement.Executor != workexecution.Agent ||
		item.Placement.HostID != item.TargetID {
		return false
	}
	if task.Action == workexecution.ActionMove {
		return matchesMoveEdge(task, item) && item.Input.ID == moveEdgeInputID(task, item.ID)
	}
	if task.Action == workexecution.ActionDeploy {
		if workexecution.IsGitRefreshPrune(task, item) {
			return item.Input.ID == ids.DeriveAt(
				ids.KindPlan,
				task.CreatedAt,
				item.ID,
				gitEdgePruneInputKind,
			)
		}
		return matchesGitRefreshEdge(task, item) &&
			item.Input.ID == ids.DeriveAt(ids.KindPlan, task.CreatedAt, task.ID, ApplyKind)
	}
	return task.Action == TaskAction && item.TargetID == task.TargetID && *item.Input == task.Intent
}

func matchesMoveEdge(task workexecution.Task, item workexecution.Item) bool {
	return task.Action == workexecution.ActionMove && task.ExpectedItems > 1 && task.Scope.EnvironmentID != "" &&
		ids.Validate(ids.KindService, task.TargetID) == nil && ids.Validate(ids.KindHost, item.TargetID) == nil &&
		ids.Validate(
			ids.KindWorkItem,
			item.ID,
		) == nil && item.Operation == workexecution.PublicIngress && item.TaskID == task.ID &&
		item.Placement == (workexecution.Placement{Executor: workexecution.Agent, HostID: item.TargetID}) &&
		len(
			item.Claims,
		) == 1 &&
		item.Claims[0] == (workexecution.Claim{HostID: item.TargetID, ScopeID: item.TargetID}) &&
		len(item.Dependencies) != 0
}

func matchesMoveReservation(task workexecution.Task, state storage.State) bool {
	return state.Move != nil && state.Move.TaskID == task.ID &&
		state.Move.ServiceID == task.TargetID &&
		state.Move.EnvironmentID == task.Scope.EnvironmentID
}
