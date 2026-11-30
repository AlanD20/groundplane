package publicingressoperator

import (
	"context"
	"time"

	"github.com/AlanD20/groundplane/internal/common/ingressexecution"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/controller/workdispatch"
	"github.com/AlanD20/groundplane/internal/infra/etcd"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	storage "github.com/AlanD20/groundplane/internal/infra/etcd/publicingress"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

type capturedGitPrune struct {
	request etcd.DirectReleasePreparation
	state   storage.State
	plan    ingressexecution.RestoredPrivateEdgePrunePlan
	guards  []keyvalue.Condition
}

func (work *Work) captureGitPrune(
	ctx context.Context,
	view workqueue.View,
) (capturedGitPrune, error) {
	var captured capturedGitPrune
	task := view.Task.Task
	if work.gitPrune == nil || !task.PublicationComplete || task.FinishedAt != nil || task.CollectionStartedAt != nil ||
		!matchesHost(task, view.Item.Item) {
		return captured, conflict("Git edge prune has no configured Work owner")
	}
	owner := work.gitPrune
	request, preparation, err := owner.ledger.ReadDirectReleaseTaskPreparation(
		ctx,
		view.Task,
		view.ReadRevision,
	)
	if err != nil {
		return captured, err
	}
	if err := request.MatchGitRefreshPruneWork(view.Task.Task, view.Item.Item); err != nil {
		return captured, err
	}
	plan, input, err := owner.readGitPrunePlanRecord(ctx, view)
	if err != nil {
		return captured, err
	}
	state, err := owner.edge.ReadAt(ctx, plan.HostID, view.ReadRevision)
	if err != nil {
		return captured, err
	}
	if state.Revision <= 0 || state.Revision > view.ReadRevision ||
		!state.MatchesGitRefreshPruneCapture(request.GitRefresh.Reservation, plan.Capture) {
		return captured, conflict("Git edge prune lost its exact held staged manifest")
	}
	return capturedGitPrune{
		request: request,
		state:   state,
		plan:    plan,
		guards: []keyvalue.Condition{
			preparation, input, {Key: storage.Key(state.HostID), ModRevision: state.Revision},
		},
	}, nil
}

func (work *Work) admitGitPrune(ctx context.Context, request workqueue.Assignment, at time.Time) (
	workdispatch.Decision, error,
) {
	item, identity := request.Item.Item, request.Executor.Record.Identity
	if request.DecisionOnly || identity.Executor != workexecution.Agent || identity.HostID != item.Placement.HostID ||
		item.ActiveAttemptID != "" || item.Phase != workexecution.Ready || item.ForwardRevoked ||
		!at.Before(item.Deadline) {
		return workdispatch.Decision{}, conflict("Git edge prune cannot use this Host assignment")
	}
	view := workqueue.View{
		Task:         request.Task,
		Item:         request.Item,
		ReadRevision: request.ReadRevision,
	}
	captured, err := work.captureGitPrune(ctx, view)
	if err != nil {
		return workdispatch.Decision{}, err
	}
	guard, _, err := work.gitPrune.authorizeGitPruneDirection(ctx, view, request.Direction)
	if err != nil {
		return workdispatch.Decision{}, err
	}
	return workdispatch.Decision{
		Disposition: workdispatch.Dispatch, Deadline: item.Deadline,
		Change: workqueue.Change{Conditions: append(captured.guards, guard...)},
	}, nil
}

// AuthorizeAgentStartWithPruneCompletion prepares the native Start authority
// and, only after exact staged evidence, a bounded completion permission.
func (work *Work) AuthorizeAgentStartWithPruneCompletion(
	ctx context.Context,
	view workqueue.ResumeView,
) (workqueue.Change, *agentpb.RestoredPrivateEdgePruneCompletionGrant, error) {
	attempt, item := view.Attempt.Attempt, view.Work.Item.Item
	if !workexecution.IsGitRefreshPrune(view.Work.Task.Task, item) {
		change, err := work.AuthorizeAgentStart(ctx, view)
		return change, nil, err
	}
	if !view.CurrentExecutor || !view.ActiveAttempt || item.Phase != workexecution.Assigned ||
		attempt.StartedAt != nil || attempt.FinishedAt != nil || workexecution.ValidateDelivery(item, attempt) != nil {
		return workqueue.Change{}, nil, conflict("Git edge prune requires its fresh assigned attempt")
	}
	captured, err := work.captureGitPrune(ctx, view.Work)
	if err != nil {
		return workqueue.Change{}, nil, err
	}
	guards, _, err := work.gitPrune.authorizeGitPruneDirection(ctx, view.Work, attempt.Direction)
	if err != nil {
		return workqueue.Change{}, nil, err
	}
	change := workqueue.Change{Conditions: append(captured.guards, guards...)}
	if attempt.Direction == workexecution.Recovery {
		return work.prepareGitPruneRecoveryStart(ctx, view, captured, change)
	}
	live, err := work.observeGitPruneStart(ctx, view, captured)
	if err != nil {
		return workqueue.Change{}, nil, err
	}
	change.Conditions = append(change.Conditions, live...)
	change, err = stageGitPruneStart(change, attempt)
	return change, nil, err
}

func (work *Work) observeGitPruneStart(ctx context.Context, view workqueue.ResumeView, captured capturedGitPrune) (
	[]keyvalue.Condition, error,
) {
	owner := work.gitPrune
	restored, err := owner.readGitPruneRestoration(ctx, view.Work, captured.request)
	if err != nil {
		return nil, err
	}
	if restored.Item.Revision <= captured.state.Revision ||
		!gitPruneRestorationAccounted(restored.Item.Item) {
		return nil, conflict(
			"Git edge prune Start lost its later workload restoration",
		)
	}
	proven, err := owner.prove(ctx, view.Work, captured.request, restored)
	if err != nil {
		return nil, err
	}
	if !gitRefreshGuardsAt(proven, view.Work.ReadRevision) {
		return nil, conflict(
			"Git edge prune Start has no guarded restored workload proof",
		)
	}
	current, err := owner.observeGitPruneCapture(
		ctx,
		captured.state,
		captured.request.GitRefresh.Reservation,
		captured.request.Intent.ID,
	)
	if err != nil {
		return nil, err
	}
	exact := ingressexecution.RestoredPrivateEdgePrunePlan{
		HostID:  captured.plan.HostID,
		TaskID:  captured.plan.TaskID,
		Capture: current,
	}
	if err := ingressexecution.ValidateRestoredPrivateEdgePruneAssignment(view.Attempt.Attempt, exact); err != nil {
		return nil, err
	}
	return append(proven, keyvalue.Condition{
		Key: workqueue.ItemKey(restored.Item.Item.ID), ModRevision: restored.Item.Revision,
	}), nil
}
