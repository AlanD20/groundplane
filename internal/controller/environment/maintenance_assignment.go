package environment

import (
	"context"
	"time"

	upgrade "github.com/AlanD20/groundplane/internal/common/controllerupgrade"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/controller/workdispatch"
	"github.com/AlanD20/groundplane/internal/infra/etcd/agentregistration"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

// AssignMaintenanceRetry admits at most the next recovery of the pinned item.
// Repeated delivery reads its capture. It never approves an unrelated task or
// a second recovery after the repair attempt has finished.
func (owner *Work) AssignMaintenanceRetry(
	ctx context.Context,
	plan upgrade.MaintenanceJournal,
	authorization agentregistration.WorkAuthorization,
) (*agentpb.EnvironmentProvisionAssignment, error) {
	if err := plan.Validate(); err != nil {
		return nil, err
	}
	at := time.Now().UTC()
	pinned, agent := plan.ExpiredAssignment, authorization.Identity()
	if plan.Phase != upgrade.MaintenanceRepairing || at.Before(plan.StartedAt) || !at.Before(plan.Deadline) ||
		pinned.Executor.HostID != agent.HostID || pinned.Executor.AgentID != agent.AgentID ||
		agent.Generation < pinned.Executor.Generation {
		return nil, maintenanceAssignmentChanged()
	}
	ctx, cancel := context.WithDeadline(ctx, plan.Deadline)
	defer cancel()
	guards, err := authorization.Conditions()
	if err != nil {
		return nil, err
	}
	view, err := owner.queue.ReadWork(ctx, pinned.TaskID, pinned.WorkItemID, 0)
	if err != nil {
		return nil, err
	}
	item := view.Item.Item
	if item.AttemptNumber > pinned.Number {
		if item.AttemptNumber != pinned.Number+1 || item.ActiveAttemptID == "" {
			return nil, maintenanceAssignmentChanged()
		}
		return owner.loadMaintenanceAssignment(ctx, plan, item.ActiveAttemptID, agent)
	}
	ready, err := owner.PrepareMaintenanceRetry(ctx, plan, authorization)
	if err != nil {
		return nil, err
	}
	entry, err := owner.queue.ReadReadyEntry(ctx, ready)
	if err != nil {
		return nil, err
	}
	at = time.Now().UTC()
	candidate, err := owner.queue.ReadCandidate(ctx, entry, agent, at, nil)
	if err != nil {
		return nil, err
	}
	request := candidate.Assignment
	if candidate.Wait != nil || candidate.Stopped || candidate.RetryDue ||
		request.Item.Revision != ready.Item.Revision || request.Item.Item.AttemptNumber != pinned.Number ||
		request.Direction != workexecution.Recovery || request.Executor.Record.Identity != agent {
		return nil, maintenanceAssignmentChanged()
	}
	decision, err := owner.Admit(ctx, request, at)
	if err != nil {
		return nil, err
	}
	defer keyvalue.ClearMutationValues(decision.Change.Mutations)
	if decision.Disposition != workdispatch.Dispatch {
		return nil, maintenanceAssignmentChanged()
	}
	request.AttemptID, request.At = ids.New(ids.KindAttempt), at
	request.Deadline = decision.Deadline
	if plan.Deadline.Before(request.Deadline) {
		request.Deadline = plan.Deadline
	}
	change, attempt, err := workqueue.PrepareAssignment(request)
	if err != nil {
		return nil, err
	}
	defer keyvalue.ClearMutationValues(change.Mutations)
	result, err := owner.queue.Commit(ctx, workqueue.Change{Conditions: guards}, change, decision.Change)
	keyvalue.ClearValues(result.FailureReads)
	if err != nil {
		return nil, err
	}
	if !result.Succeeded {
		return nil, maintenanceAssignmentChanged()
	}
	return owner.loadMaintenanceAssignment(ctx, plan, attempt.ID, agent)
}

func (owner *Work) loadMaintenanceAssignment(ctx context.Context,
	plan upgrade.MaintenanceJournal, attemptID string, agent workexecution.Identity,
) (*agentpb.EnvironmentProvisionAssignment, error) {
	pinned := plan.ExpiredAssignment
	view, err := owner.queue.ReadResume(ctx, pinned.TaskID, pinned.WorkItemID, attemptID, agent)
	if err != nil {
		return nil, err
	}
	attempt, item := view.Attempt.Attempt, view.Work.Item.Item
	if !view.ActiveAttempt || !view.CurrentExecutor || attempt.FinishedAt != nil ||
		attempt.Number != pinned.Number+1 || attempt.Direction != workexecution.Recovery ||
		attempt.AssignedAt.Before(plan.StartedAt) || attempt.Deadline.After(plan.Deadline) ||
		attempt.Input != pinned.Input || item.Operation != workexecution.Environment ||
		view.Work.Task.Task.Action != workexecution.ActionCreate {
		return nil, maintenanceAssignmentChanged()
	}
	return owner.LoadWorkAssignment(ctx, view)
}
