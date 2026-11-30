package environment

import (
	"context"
	"time"

	upgrade "github.com/AlanD20/groundplane/internal/common/controllerupgrade"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/agentregistration"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"github.com/AlanD20/groundplane/pkg/errs"
)

// MaintenanceCatalogue reads the existing executor contract before a scoped
// worker opens its socket. It also proves the only occupied local slot is the
// exact unstarted assignment this operation is authorized to recover.
func (owner *Work) MaintenanceCatalogue(
	ctx context.Context, plan upgrade.MaintenanceJournal,
) ([]workexecution.Operation, error) {
	if err := plan.Validate(); err != nil {
		return nil, err
	}
	at := time.Now().UTC()
	if (plan.Phase != upgrade.MaintenanceArmed && plan.Phase != upgrade.MaintenanceRepairing) ||
		at.Before(plan.StartedAt) || !at.Before(plan.Deadline) {
		return nil, maintenanceAssignmentChanged()
	}
	pinned := plan.ExpiredAssignment
	view, err := owner.queue.ReadResume(ctx, pinned.TaskID, pinned.WorkItemID, pinned.ID, pinned.Executor)
	if err != nil {
		return nil, err
	}
	item, attempt := view.Work.Item.Item, view.Attempt.Attempt
	if !view.ActiveAttempt || view.Work.ReadRevision < plan.ReadRevision ||
		view.Work.Task.Task.Action != workexecution.ActionCreate ||
		item.Operation != workexecution.Environment || item.AttemptNumber != pinned.Number ||
		!workexecution.SameAssignment(attempt, pinned) || attempt.StartedAt != nil ||
		attempt.FinishedAt != nil || view.Checkpoint.Record != nil {
		return nil, maintenanceAssignmentChanged()
	}
	if err := owner.queue.RequireSoleMaintenanceSlot(ctx, pinned, view.Work.ReadRevision); err != nil {
		return nil, err
	}
	executor, err := owner.queue.ReadExecutor(ctx, item.Placement)
	if err != nil {
		return nil, err
	}
	current := executor.Record.Identity
	if current.Executor != pinned.Executor.Executor || current.HostID != pinned.Executor.HostID ||
		current.AgentID != pinned.Executor.AgentID || current.Generation < pinned.Executor.Generation ||
		executor.Revision != view.ExecutorRevision {
		return nil, maintenanceAssignmentChanged()
	}
	return executor.Record.Operations, nil
}

// PrepareMaintenanceRetry settles only the pinned expired recovery attempt
// and publishes one native Retry. It keeps the first failure and grants no
// host effect. Assignment and Start still belong to the authenticated Agent
// channel, and only that Agent can report completed cleanup.
func (owner *Work) PrepareMaintenanceRetry(
	ctx context.Context, plan upgrade.MaintenanceJournal, authorization agentregistration.WorkAuthorization,
) (workqueue.View, error) {
	at := time.Now().UTC()
	if err := plan.Validate(); err != nil {
		return workqueue.View{}, err
	}
	if plan.Phase != upgrade.MaintenanceRepairing || at.Before(plan.StartedAt) || !at.Before(plan.Deadline) {
		return workqueue.View{}, maintenanceAssignmentChanged()
	}
	ctx, cancel := context.WithDeadline(ctx, plan.Deadline)
	defer cancel()
	guards, err := authorization.Conditions()
	if err != nil {
		return workqueue.View{}, err
	}
	pinned, agent := plan.ExpiredAssignment, authorization.Identity()
	if pinned.Executor.AgentID != agent.AgentID || pinned.Executor.HostID != agent.HostID ||
		agent.Generation < pinned.Executor.Generation {
		return workqueue.View{}, maintenanceAssignmentChanged()
	}
	view, err := owner.queue.ReadResume(ctx, pinned.TaskID, pinned.WorkItemID, pinned.ID, pinned.Executor)
	if err != nil {
		return workqueue.View{}, err
	}
	task, item, actual := view.Work.Task.Task, view.Work.Item.Item, view.Attempt.Attempt
	if task.Action != workexecution.ActionCreate || task.CollectionStartedAt != nil ||
		item.Operation != workexecution.Environment || item.TargetID != task.Scope.EnvironmentID ||
		item.AttemptNumber != pinned.Number || view.Work.ReadRevision < plan.ReadRevision ||
		!workexecution.SameAssignment(pinned, actual) || actual.StartedAt != nil || view.Checkpoint.Record != nil {
		return workqueue.View{}, maintenanceAssignmentChanged()
	}
	if view.ActiveAttempt {
		if agent == pinned.Executor {
			err = owner.ExpireUnstarted(ctx, view, authorization, at)
		} else {
			err = owner.ReconcileInterrupted(ctx, view, authorization)
		}
		if err != nil {
			return workqueue.View{}, err
		}
	}
	current, previous, err := owner.queue.ReadAttempt(ctx, pinned.TaskID, pinned.WorkItemID, pinned.Number, 0)
	if err != nil {
		return workqueue.View{}, err
	}
	if !workexecution.SameAssignment(pinned, previous.Attempt) || previous.Attempt.StartedAt != nil ||
		previous.Attempt.FinishedAt == nil || previous.Attempt.Outcome != workexecution.Failed ||
		current.Item.Item.AttemptNumber != pinned.Number || current.Item.Item.ActiveAttemptID != "" {
		return workqueue.View{}, maintenanceAssignmentChanged()
	}
	// A repeated request can read its queued Retry but cannot enqueue another
	// one once the next assignment exists.
	if current.Item.Item.Phase == workexecution.Ready && current.Item.Item.Cleanup == workexecution.CleanupStopped {
		return current, nil
	}
	if current.Item.Item.Phase != workexecution.Attention || current.Item.Item.Cleanup != workexecution.CleanupStopped {
		return workqueue.View{}, maintenanceAssignmentChanged()
	}
	change, err := owner.PrepareWorkRetry(
		ctx, current.Task, current.Item, previous, current.ReadRevision, time.Now().UTC(),
	)
	if err != nil {
		return workqueue.View{}, err
	}
	defer keyvalue.ClearMutationValues(change.Mutations)
	result, err := owner.queue.Commit(ctx, workqueue.Change{Conditions: guards}, change)
	keyvalue.ClearValues(result.FailureReads)
	if err != nil {
		return workqueue.View{}, err
	}
	if !result.Succeeded {
		return workqueue.View{}, maintenanceAssignmentChanged()
	}
	return owner.queue.ReadWork(ctx, pinned.TaskID, pinned.WorkItemID, 0)
}

func maintenanceAssignmentChanged() error {
	return errs.New(errs.KindStateConflict, "Environment maintenance requires its exact captured unstarted recovery")
}
