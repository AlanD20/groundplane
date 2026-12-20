package backingservices

import (
	"context"
	"time"

	backingmodel "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/controller/workdispatch"
	backingrecords "github.com/AlanD20/groundplane/internal/infra/etcd/backingservices"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"github.com/AlanD20/groundplane/pkg/errs"
)

const managedPostgresAdoptionAttemptTimeout = 15 * time.Minute

func (owner *InstanceRestoreWork) Admit(
	ctx context.Context,
	request workqueue.Assignment,
	at time.Time,
) (workdispatch.Decision, error) {
	var zero workdispatch.Decision
	item, task := request.Item.Item, request.Task.Task
	executor := request.Executor.Record
	if request.DecisionOnly || !backingChangeWork(task, item) ||
		item.Placement.HostID != executor.Identity.HostID || executor.Identity.Executor != workexecution.Agent || at.IsZero() {
		return zero, errs.New(errs.KindStateConflict, "Backing Service change cannot acquire this Agent assignment")
	}
	view := workqueue.View{Task: request.Task, Item: request.Item, ReadRevision: request.ReadRevision}
	if request.Direction == workexecution.Recovery && item.ID == backingrecords.ManagedPostgresAdoptionWorkID(task) {
		ledger := owner.managedAdoptionFence
		if ledger == nil {
			return zero, invalidManagedPostgresAdoptionAdmission()
		}
		authority, err := ledger.backings.ReadManagedPostgresAdoptionRecoveryAuthority(ctx, ledger.queue,
			view, request.Executor, ledger.volumeRoot, at)
		if err != nil {
			return zero, err
		}
		return workdispatch.Decision{
			Disposition: workdispatch.Dispatch,
			Deadline:    item.Deadline,
			Change:      authority,
		}, nil
	}
	if request.Direction != workexecution.Forward {
		return zero, errs.New(errs.KindStateConflict, "Backing Service change cannot acquire this Agent assignment")
	}
	deadline := item.Deadline
	if task.Deadline.Before(deadline) {
		deadline = task.Deadline
	}
	if item.ID == backingrecords.ManagedPostgresAdoptionWorkID(task) {
		ledger := owner.managedAdoptionFence
		if ledger == nil {
			return zero, invalidManagedPostgresAdoptionAdmission()
		}
		if !at.Before(deadline) {
			stop, err := workqueue.PrepareStop(request.Task, workexecution.Cancelled, at)
			return workdispatch.Decision{Disposition: workdispatch.Advance, Change: stop}, err
		}
		authority, err := ledger.backings.ReadUnassignedManagedPostgresAdoptionAuthority(ctx, ledger.queue,
			view, request.Executor, ledger.volumeRoot, at)
		if err != nil {
			return zero, err
		}
		attemptDeadline := at.Add(managedPostgresAdoptionAttemptTimeout)
		if deadline.Before(attemptDeadline) {
			attemptDeadline = deadline
		}
		return workdispatch.Decision{
			Disposition: workdispatch.Dispatch,
			Deadline:    attemptDeadline,
			Change:      authority,
		}, nil
	}
	if !at.Before(deadline) {
		authority, err := owner.readUnassignedBackingRevocation(ctx, view, at)
		if err != nil {
			return zero, err
		}
		stop, err := workqueue.PrepareStop(request.Task, workexecution.Cancelled, at)
		if err != nil {
			return zero, err
		}
		joined, err := workqueue.JoinChanges(stop, authority)
		return workdispatch.Decision{Disposition: workdispatch.Advance, Change: joined}, err
	}
	if task.Action == workexecution.ActionRestore && owner.restoreDesired == nil {
		return zero, errs.New(
			errs.KindRequestUnavailable,
			"Backing Service change has no configured serving publication owner",
		)
	}
	if request.Executor.Revision <= 0 || request.Executor.Revision > request.ReadRevision ||
		!executor.Allows(workexecution.BackingChange) {
		return zero, errs.New(
			errs.KindAgentReadinessChanged,
			"The assigned Agent is unavailable for Backing Service changes",
		)
	}
	if task.Action == workexecution.ActionUpdate {
		if owner.restoreDesired == nil || !executor.AllowsPostgresRuntimeChange() {
			return zero, errs.New(
				errs.KindAgentReadinessChanged,
				"The assigned Agent is unavailable for PostgreSQL runtime changes",
			)
		}
		authority, err := owner.changes.ReadUnassignedPostgresRuntimeChangeAuthority(ctx, request, at)
		if err != nil {
			return zero, err
		}
		return workdispatch.Decision{Disposition: workdispatch.Dispatch, Deadline: deadline, Change: authority}, nil
	}
	if task.Action == workexecution.ActionRollback {
		mode, err := owner.changes.ReadUnassignedPostgresRollbackMode(ctx, view)
		if err != nil {
			return zero, err
		}
		if mode == backingmodel.Managed {
			if owner.managedPostgresRollbackDesired == nil {
				return zero, errs.New(
					errs.KindRequestUnavailable,
					"Managed PostgreSQL rollback has no configured serving publication owner",
				)
			}
			if !executor.AllowsManagedPostgresRollback() {
				return zero, errs.New(
					errs.KindAgentReadinessChanged,
					"The assigned Agent does not support Managed PostgreSQL rollback",
				)
			}
		} else if owner.postgresRollbackDesired == nil {
			return zero, errs.New(errs.KindRequestUnavailable, "Backing Service change has no configured serving publication owner")
		}
	}
	authority, err := owner.changes.ReadUnassignedAuthority(ctx, view, true)
	if err != nil {
		return zero, err
	}
	authority.Conditions = append(authority.Conditions, keyvalue.Condition{
		Key: workqueue.ExecutorKey(executor.Identity), ModRevision: request.Executor.Revision})
	return workdispatch.Decision{Disposition: workdispatch.Dispatch, Deadline: deadline, Change: authority}, nil
}

func (owner *InstanceRestoreWork) Assign(ctx context.Context, request workqueue.Assignment, authority workqueue.Change,
) (workexecution.Attempt, keyvalue.TransactionResult, error) {
	if request.Task.Task.Action == workexecution.ActionRestore {
		return owner.changes.AssignInstanceRestore(ctx, request)
	}
	if request.Task.Task.Action == workexecution.ActionRollback {
		return owner.changes.AssignPostgresRollback(ctx, request)
	}
	return workdispatch.CommitAssignment(ctx, owner.queue, request, authority)
}

func (owner *InstanceRestoreWork) Stop(ctx context.Context, task workqueue.TaskSnapshot, item workqueue.ItemSnapshot,
	at time.Time,
) (workqueue.Change, error) {
	if task.Task.Stop == nil || !backingChangeWork(task.Task, item.Item) {
		return workqueue.Change{}, errs.New(errs.KindStateConflict, "Backing Service change has no matching Task stop")
	}
	view, err := owner.queue.ReadWork(ctx, task.Task.ID, item.Item.ID, 0)
	if err != nil {
		return workqueue.Change{}, err
	}
	if view.Task.Revision != task.Revision || view.Item.Revision != item.Revision {
		return workqueue.Change{}, errs.New(
			errs.KindStateConflict,
			"Backing Service change changed before cancellation",
		)
	}
	revoke, err := workqueue.PrepareRevocation(view.Task, view.Item, view.Task.Task.Stop.Outcome, at)
	if err != nil {
		return workqueue.Change{}, err
	}
	if view.Item.Item.ActiveAttemptID != "" {
		// Revoke future work without releasing the active attempt or its
		// physical authority. Native reconciliation proves what was applied.
		return revoke, nil
	}
	authority, err := owner.readUnassignedBackingRevocation(ctx, view, at)
	if err != nil {
		return workqueue.Change{}, err
	}
	return workqueue.JoinChanges(revoke, authority)
}

func (owner *InstanceRestoreWork) readUnassignedBackingRevocation(
	ctx context.Context,
	view workqueue.View,
	at time.Time,
) (workqueue.Change, error) {
	if view.Item.Item.ID == backingrecords.ManagedPostgresAdoptionWorkID(view.Task.Task) {
		ledger := owner.managedAdoptionFence
		if ledger == nil {
			return workqueue.Change{}, invalidManagedPostgresAdoptionAdmission()
		}
		return ledger.backings.PrepareUnassignedManagedPostgresAdoptionRevocation(
			ctx,
			ledger.queue,
			view,
			ledger.volumeRoot,
		)
	}
	if view.Task.Task.Action == workexecution.ActionUpdate {
		return owner.changes.ReadUnassignedPostgresRuntimeChangeRevocation(ctx, view, at)
	}
	return owner.changes.ReadUnassignedAuthority(ctx, view, false)
}

func backingChangeWork(task workexecution.Task, item workexecution.Item) bool {
	return (task.Action == workexecution.ActionRestore || task.Action == workexecution.ActionRollback || task.Action == workexecution.ActionUpdate) &&
		item.Operation == workexecution.BackingChange &&
		item.TaskID == task.ID &&
		item.Placement.Executor == workexecution.Agent
}
