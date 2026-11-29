// Package privateorigin owns native execution of reviewed private-origin
// publication on one authenticated Host.
package privateorigin

import (
	"context"
	"time"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/ingressexecution"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/controller/hostplacement"
	"github.com/AlanD20/groundplane/internal/controller/workdispatch"
	"github.com/AlanD20/groundplane/internal/infra/etcd/hostbindings"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	storage "github.com/AlanD20/groundplane/internal/infra/etcd/privateorigin"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

const recoveryTimeout = 2 * time.Minute

type Work struct {
	reader    hostbindings.Reader
	queue     *workqueue.Repository
	placement *hostplacement.Resolver
}

func New(reader hostbindings.Reader, queue *workqueue.Repository) (*Work, error) {
	if queue == nil {
		return nil, errs.New(errs.KindInternal, "private origin requires native work storage")
	}
	placement, err := hostplacement.New(reader)
	if err != nil {
		return nil, err
	}
	return &Work{reader: reader, queue: queue, placement: placement}, nil
}

func (work *Work) Admit(
	ctx context.Context,
	request workqueue.Assignment,
	at time.Time,
) (workdispatch.Decision, error) {
	task, item, executor := request.Task.Task, request.Item.Item, request.Executor.Record.Identity
	if request.DecisionOnly || executor.Executor != workexecution.Agent || executor.HostID != item.TargetID {
		return workdispatch.Decision{}, conflict("private origin assignment belongs to another Host")
	}
	view := workqueue.View{Task: request.Task, Item: request.Item, ReadRevision: request.ReadRevision}
	capture, err := work.captured(ctx, view)
	if err != nil {
		return workdispatch.Decision{}, err
	}
	if request.Direction == workexecution.Recovery {
		if !capture.state.Record.Authorized {
			return workdispatch.Decision{}, conflict("private origin recovery has no previously granted effect")
		}
		if !at.Before(item.Deadline) {
			change, err := workqueue.PrepareCleanupRetryExpiry(request.Task, request.Item, at)
			return workdispatch.Decision{Disposition: workdispatch.NeedsAttention, Change: change}, err
		}
		return workdispatch.Decision{
			Disposition: workdispatch.Dispatch,
			Deadline:    item.Deadline,
			Change:      capture.guard(),
		}, nil
	}
	if request.Direction != workexecution.Forward || capture.state.Record.Authorized {
		return workdispatch.Decision{}, conflict("private origin forward authorization has already been granted")
	}
	if task.Stop != nil || item.ForwardRevoked || !at.Before(item.Deadline) ||
		executor != capture.plan.Record.Executor ||
		request.Executor.Record.ProcessGeneration != capture.plan.Record.ProcessGeneration {
		change, err := work.cancelUnstarted(view, capture, at)
		return workdispatch.Decision{Disposition: workdispatch.Settle, Change: change}, err
	}
	grant, stale, err := work.authorizeForward(ctx, capture, executor)
	defer keyvalue.ClearMutationValues(grant.Mutations)
	if err != nil {
		return workdispatch.Decision{}, err
	}
	if stale {
		change, err := work.cancelUnstarted(view, capture, at)
		return workdispatch.Decision{Disposition: workdispatch.Settle, Change: change}, err
	}
	// Assignment proves the same authority without granting the host effect.
	return workdispatch.Decision{Disposition: workdispatch.Dispatch, Deadline: item.Deadline,
		Change: workqueue.Change{Conditions: grant.Conditions}}, nil
}

func (work *Work) AuthorizeAgentStart(ctx context.Context, view workqueue.ResumeView) (workqueue.Change, error) {
	capture, err := work.openAssignment(ctx, view)
	if err != nil {
		return workqueue.Change{}, err
	}
	attempt := view.Attempt.Attempt
	if attempt.StartedAt != nil {
		return workqueue.Change{}, conflict("private origin Start has no fresh assignment")
	}
	if attempt.Direction == workexecution.Recovery {
		return capture.guard(), nil
	}
	if capture.state.Record.Authorized || view.Work.Task.Task.Stop != nil || view.Work.Item.Item.ForwardRevoked {
		return workqueue.Change{}, conflict("private origin forward Start is no longer authorized")
	}
	grant, stale, err := work.authorizeForward(ctx, capture, attempt.Executor)
	if stale {
		return workqueue.Change{}, conflict("private origin serving authority changed before Start")
	}
	return grant, err
}

func (work *Work) LoadWorkAssignment(ctx context.Context, view workqueue.ResumeView,
) (*agentpb.PrivateOriginAssignment, error) {
	capture, err := work.openAssignment(ctx, view)
	if err != nil {
		return nil, err
	}
	return ingressexecution.EncodePrivateOriginAssignment(view.Attempt.Attempt, capture.plan.Record.Capture)
}

func (work *Work) authorizeForward(ctx context.Context, capture capturedWork,
	executor workexecution.Identity,
) (workqueue.Change, bool, error) {
	current, err := work.forwardAuthorityCurrent(ctx, capture.plan)
	if err != nil || !current {
		return workqueue.Change{}, err == nil, err
	}
	selected, err := work.placement.ResolveRemote(
		ctx,
		executor.HostID,
		capture.plan.ReadRevision,
		workexecution.PrivateOrigin,
	)
	if err != nil {
		return workqueue.Change{}, false, err
	}
	if selected.Identity != executor || selected.ProcessGeneration != capture.plan.Record.ProcessGeneration {
		return workqueue.Change{}, true, nil
	}
	change, err := storage.PrepareAuthorize(capture.plan, capture.state, selected.Identity, selected.ProcessGeneration,
		selected.Conditions)
	return change, false, err
}

func (work *Work) forwardAuthorityCurrent(ctx context.Context, plan keyvalue.Versioned[storage.Plan],
) (bool, error) {
	conditions := plan.Record.Guards
	keys := make([]string, len(conditions))
	for index, condition := range conditions {
		if condition.Prefix {
			return false, errs.New(errs.KindInternal, "private origin capture has a non-exact authority comparison")
		}
		keys[index] = condition.Key
	}
	read, err := work.reader.GetMany(ctx, keyvalue.GetManyRequest{Keys: keys, Revision: plan.ReadRevision})
	if err != nil {
		return false, err
	}
	if read == nil {
		return false, errs.New(errs.KindInternal, "private origin authority snapshot is unavailable")
	}
	defer keyvalue.ClearValues(read.Values)
	if read.ReadRevision != plan.ReadRevision || len(read.Values) != len(keys) {
		return false, errs.New(errs.KindInternal, "private origin authority snapshot is incomplete")
	}
	current := true
	for index, value := range read.Values {
		if value != nil &&
			(value.Key != keys[index] || value.ModRevision <= 0 || value.ModRevision > plan.ReadRevision) {
			return false, errs.New(errs.KindInternal, "private origin authority snapshot has invalid revisions")
		}
		current = current && keyvalue.RevisionOf(value) == conditions[index].ModRevision
	}
	return current, nil
}

func (work *Work) openAssignment(ctx context.Context, view workqueue.ResumeView) (capturedWork, error) {
	attempt := view.Attempt.Attempt
	if !view.CurrentExecutor || !view.ActiveAttempt ||
		workexecution.ValidateDelivery(view.Work.Item.Item, attempt) != nil {
		return capturedWork{}, conflict("private origin has no bound active Agent assignment")
	}
	capture, err := work.captured(ctx, view.Work)
	if err != nil {
		return capturedWork{}, err
	}
	if attempt.Direction == workexecution.Forward && attempt.Executor != capture.plan.Record.Executor ||
		attempt.Direction == workexecution.Recovery && !capture.state.Record.Authorized {
		return capturedWork{}, conflict("private origin assignment does not match its retained authority")
	}
	return capture, nil
}

type capturedWork struct {
	plan  keyvalue.Versioned[storage.Plan]
	state keyvalue.Versioned[storage.State]
}

func (capture capturedWork) guard() workqueue.Change {
	plan, state := storage.PlanGuard(capture.plan), storage.StateGuard(capture.state)
	return workqueue.Change{Conditions: append(plan.Conditions, state.Conditions...)}
}

func (work *Work) captured(ctx context.Context, view workqueue.View) (capturedWork, error) {
	task, item := view.Task.Task, view.Item.Item
	if view.ReadRevision <= 0 || !task.PublicationComplete || !matches(task, item) {
		return capturedWork{}, conflict("private origin work has no exact published Task input")
	}
	plan, err := work.readPlan(ctx, task, item, view.ReadRevision)
	if err != nil {
		return capturedWork{}, err
	}
	input := plan.Record.Capture
	if plan.Revision <= 0 || plan.ReadRevision != view.ReadRevision || input.TaskID != task.ID ||
		input.HostID != item.TargetID || input.EnvironmentID != task.Scope.EnvironmentID ||
		serviceOriginAction(task.Action) && input.ServiceID != task.TargetID {
		return capturedWork{}, conflict("private origin plan belongs to another Host or Environment")
	}
	digest, err := input.SHA256()
	if err != nil || item.Input.SHA256 != digest {
		return capturedWork{}, conflict("private origin plan changed after Work publication")
	}
	state, err := storage.ReadState(ctx, work.reader, input.HostID, view.ReadRevision)
	if err != nil {
		return capturedWork{}, err
	}
	if state.Revision <= 0 || state.ReadRevision != view.ReadRevision ||
		!state.Record.OwnsPending(input.TaskID, plan.Record.WorkItemID) {
		return capturedWork{}, conflict("private origin publication is no longer pending for this Work")
	}
	return capturedWork{plan: plan, state: state}, nil
}

func (work *Work) readPlan(ctx context.Context, task workexecution.Task, item workexecution.Item, revision int64,
) (keyvalue.Versioned[storage.Plan], error) {
	if serviceOriginAction(task.Action) {
		return storage.ReadWorkPlan(ctx, work.reader, item.ID, revision)
	}
	return storage.ReadPlan(ctx, work.reader, task.ID, revision)
}

func matches(task workexecution.Task, item workexecution.Item) bool {
	if item.Input == nil || !matchesOriginItem(task, item) {
		return false
	}
	if serviceOriginAction(task.Action) {
		return item.Input.ID == privateOriginWorkInputID(task, item.ID)
	}
	return *item.Input == task.Intent
}

func matchesOriginItem(task workexecution.Task, item workexecution.Item) bool {
	if task.Scope.EnvironmentID == "" || item.Operation != workexecution.PrivateOrigin || item.TaskID != task.ID ||
		item.Placement.Executor != workexecution.Agent || item.Placement.HostID != item.TargetID ||
		len(
			item.Claims,
		) != 1 || item.Claims[0] != (workexecution.Claim{HostID: item.TargetID, ScopeID: item.TargetID}) {
		return false
	}
	switch task.Action {
	case workexecution.ActionApply:
		return task.ExpectedItems == 1 && task.TargetID == item.TargetID
	case workexecution.ActionDeploy, workexecution.ActionMove:
		return task.ExpectedItems > 1 && ids.Validate(ids.KindService, task.TargetID) == nil &&
			ids.Validate(ids.KindHost, item.TargetID) == nil && ids.Validate(ids.KindRoute, item.TargetName) == nil &&
			ids.Validate(ids.KindWorkItem, item.ID) == nil && len(item.Dependencies) > 0
	default:
		return false
	}
}

func serviceOriginAction(action workexecution.Action) bool {
	return action == workexecution.ActionDeploy || action == workexecution.ActionMove
}

func privateOriginWorkInputID(task workexecution.Task, workID string) string {
	return ids.DeriveAt(ids.KindPlan, task.CreatedAt, workID, string(workexecution.PrivateOrigin))
}

func conflict(message string) error { return errs.New(errs.KindStateConflict, message) }
