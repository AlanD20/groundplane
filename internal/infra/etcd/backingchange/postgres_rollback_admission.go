package backingchange

import (
	"context"
	"slices"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/backupplanning"
	"github.com/AlanD20/groundplane/internal/infra/etcd/backupruntime"
	"github.com/AlanD20/groundplane/internal/infra/etcd/environmentfence"
	"github.com/AlanD20/groundplane/internal/infra/etcd/hierarchy"
	"github.com/AlanD20/groundplane/internal/infra/etcd/hostbindings"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

const postgresRollbackStateKind = "backing-change-postgres-rollback"

type storedPostgresRollback struct {
	TaskID      string                                    `json:"task_id"`
	WorkID      string                                    `json:"work_id"`
	Forward     AttemptRef                                `json:"forward"`
	Plan        change.RollbackPlan                       `json:"plan"`
	Progress    change.RollbackCutover                    `json:"progress"`
	Locks       []backupruntime.BackupOperationLockRecord `json:"locks"`
	OwnerGuards []keyvalue.Condition                      `json:"owner_guards"`
}

type PreparedPostgresRollback struct {
	Task      workexecution.Task
	Item      workexecution.Item
	Authority workqueue.Change
}

// AssignPostgresRollback commits one assignment after reopening the exact
// reviewed rollback, including the consumer and empty-effect authority.
func (repository *Repository) AssignPostgresRollback(ctx context.Context, request workqueue.Assignment,
) (workexecution.Attempt, keyvalue.TransactionResult, error) {
	var attempt workexecution.Attempt
	var result keyvalue.TransactionResult
	if request.Task.Task.Action != workexecution.ActionRollback || request.Direction != workexecution.Forward ||
		request.DecisionOnly || request.Executor.Record.Identity.Executor != workexecution.Agent {
		return attempt, result, conflict("assignment is outside PostgreSQL rollback")
	}
	view := workqueue.View{Task: request.Task, Item: request.Item, ReadRevision: request.ReadRevision}
	guards, err := repository.readUnassignedRollback(ctx, view, true)
	if err != nil {
		return attempt, result, err
	}
	assignment, attempt, err := workqueue.PrepareAssignment(request)
	if err != nil {
		return attempt, result, err
	}
	defer keyvalue.ClearMutationValues(assignment.Mutations)
	joined, err := workqueue.JoinChanges(assignment, workqueue.Change{Conditions: guards})
	if err != nil {
		return attempt, result, err
	}
	result, err = repository.commitBoundedPostgresRollback(ctx, joined, nil)
	return attempt, result, err
}

func postgresRollbackStateKey(workID string) string { return StateKey(workID) + "/postgres-rollback" }

// PrepareDirectPostgresRollbackWork prepares the original accepted Task's
// native work and exclusivity guards. It never schedules a Docker effect.
func (repository *Repository) PrepareDirectPostgresRollbackWork(
	ctx context.Context,
	planner *backupplanning.Planner,
	accepted workqueue.TaskSnapshot,
	forwardTaskID string,
	approval workexecution.Input,
	discardCandidateWrites bool,
	at time.Time,
) (PreparedPostgresRollback, error) {
	var zero PreparedPostgresRollback
	task := accepted.Task
	if err := validateAcceptedPostgresRollback(planner, accepted, at); err != nil {
		return zero, err
	}
	source, err := repository.ReadDirectPostgresRollback(
		ctx,
		task.TargetID,
		forwardTaskID,
		approval.ID,
		discardCandidateWrites,
	)
	if err != nil {
		return zero, err
	}
	basis := postgresRollbackBasis{forward: source.Forward, plan: source.Plan, attempt: source.ForwardAttempt,
		task: source.ForwardTask, revision: source.ReadRevision, guards: source.Conditions}
	return repository.preparePostgresRollbackWork(ctx, planner, accepted, basis, approval, nil, at)
}

func validateAcceptedPostgresRollback(
	planner *backupplanning.Planner,
	accepted workqueue.TaskSnapshot,
	at time.Time,
) error {
	task := accepted.Task
	if planner == nil || accepted.Revision <= 0 || !task.PendingPreparation() ||
		task.Actor != workexecution.OperatorActor ||
		task.Action != workexecution.ActionRollback ||
		task.Stop != nil ||
		task.TargetID != task.Scope.ProjectID ||
		!backupruntime.ValidBackupRuntimeInstant(at) ||
		at.Before(task.UpdatedAt) ||
		!at.Before(task.Deadline) {
		return conflict("PostgreSQL rollback requires its original accepted Task")
	}
	return nil
}

type postgresRollbackBasis struct {
	forward  change.Plan
	plan     change.RollbackPlan
	attempt  AttemptRef
	task     workqueue.TaskSnapshot
	revision int64
	guards   []keyvalue.Condition
}

// Check the known reverse costs before granting any physical fence. Serving
// evidence and the compiled desired revision join the final measurement.
func (repository *Repository) checkLogicalPostgresRollbackFenceBudget(
	ctx context.Context,
	ref AttemptRef,
	view workqueue.ResumeView,
	forward change.Plan,
	forwardAttempt AttemptRef,
	publicationRevision int64,
	sourceGuards []keyvalue.Condition,
	locks []backupruntime.BackupOperationLockRecord,
	lockRevision int64,
) error {
	if forward.Operation != change.ReplaceWithDatabase {
		return nil
	}
	access, err := repository.preparePostgresLogicalRollbackAccess(
		ctx,
		forward,
		forwardAttempt,
		view.Work.ReadRevision,
		publicationRevision,
	)
	if err != nil {
		return err
	}
	defer keyvalue.ClearMutationValues(access.Mutations)
	release, err := repository.prepareOwnedLockReleaseWithin(ctx, snapshot{view: view, state: storedState{
		Locks: locks, LockRevision: lockRevision,
	}}, nil, keyvalue.MaximumDirectPostgresRestoreOperationsPerArm)
	if err != nil {
		return err
	}
	defer keyvalue.ClearMutationValues(release.Mutations)
	owner := workqueue.Change{Conditions: slices.Concat(sourceGuards, []keyvalue.Condition{
		{Key: workqueue.TaskKey(ref.TaskID), ModRevision: view.Work.Task.Revision},
		{Key: workqueue.ItemKey(ref.WorkID), ModRevision: view.Work.Item.Revision},
		{Key: workqueue.AttemptKey(ref.AttemptID), ModRevision: view.Attempt.Revision},
		{Key: workqueue.CheckpointKey(ref.AttemptID), ModRevision: view.Checkpoint.Revision},
		{Key: workqueue.ExecutorKey(ref.Executor), ModRevision: view.ExecutorRevision},
		{Key: workqueue.HostForwardFenceKey(ref.Executor.HostID)},
	})}
	known, err := workqueue.JoinChanges(access, release, owner)
	if err != nil {
		return err
	}
	budget, err := repository.work.Measure(ctx, known)
	if err != nil {
		return err
	}
	compares := len(keyvalue.ImageSelectionConditions(ctx, known.Conditions))
	if max(compares, len(known.Mutations)) > keyvalue.MaximumDirectPostgresRestoreOperationsPerArm ||
		budget.Bytes > keyvalue.MaximumBytes {
		return conflict("logical PostgreSQL rollback access and lock release exceed the atomic settlement budget")
	}
	return nil
}

func (repository *Repository) preparePostgresRollbackWork(
	ctx context.Context,
	planner *backupplanning.Planner,
	accepted workqueue.TaskSnapshot,
	source postgresRollbackBasis,
	approval workexecution.Input,
	managed *change.ManagedPostgresRollbackAuthority,
	at time.Time,
) (PreparedPostgresRollback, error) {
	var zero PreparedPostgresRollback
	task := accepted.Task
	if task.Scope != (workexecution.Scope{ProjectID: source.forward.BackingProject, EnvironmentID: source.forward.Environment}) {
		return zero, conflict("PostgreSQL rollback Task differs from the reviewed Backing Service scope")
	}
	logicalApproval := approval
	if managed != nil {
		logicalApproval = managed.Plan
	}
	progress, err := source.plan.NewCutover(logicalApproval)
	if err != nil {
		return zero, err
	}
	consumers, consumerGuards, err := repository.readPostgresRollbackConsumers(ctx, planner, source)
	if err != nil {
		return zero, err
	}
	host, err := hostbindings.ReadLocal(ctx, repository.store, source.revision)
	if err != nil {
		return zero, err
	}
	if host.Binding.HostID != source.attempt.Executor.HostID {
		return zero, conflict("PostgreSQL rollback requires the host retaining the original storage")
	}
	scopes := make(map[string]workexecution.Scope, len(consumers)+1)
	for _, consumer := range consumers {
		scope := workexecution.Scope{
			ProjectID:     consumer.ProjectID,
			EnvironmentID: consumer.EnvironmentID,
			TenantID:      consumer.TenantID,
		}
		if old, exists := scopes[scope.EnvironmentID]; exists && old != scope {
			return zero, conflict("PostgreSQL rollback consumer ancestry is inconsistent")
		}
		scopes[scope.EnvironmentID] = scope
	}
	consumerScopes := make([]workexecution.Scope, 0, len(scopes))
	for _, scope := range scopes {
		consumerScopes = append(consumerScopes, scope)
	}
	scopes[task.Scope.EnvironmentID] = task.Scope
	task.Intent, task.ExpectedItems, task.UpdatedAt = approval, 1, at
	item := workexecution.Item{
		ID: ids.DeriveAt(
			ids.KindWorkItem,
			task.CreatedAt,
			task.ID,
			workqueue.BackingInstanceRollbackPreparationKind,
		),
		TaskID:     task.ID,
		Operation:  workexecution.BackingChange,
		TargetID:   source.forward.Service,
		TargetName: task.TargetName,
		Placement:  workexecution.Placement{Executor: workexecution.Agent, HostID: host.Binding.HostID},
		Input:      &approval,
		Phase:      workexecution.Ready,
		Cleanup:    workexecution.CleanupNone,
		CreatedAt:  at,
		UpdatedAt:  at,
		Deadline:   task.Deadline,
	}
	fences, locks, err := repository.preparePostgresRollbackLocks(ctx, task, scopes, source.revision, at)
	if err != nil {
		return zero, err
	}
	defer keyvalue.ClearMutationValues(fences.Mutations)
	item.Claims = []workexecution.Claim{{ScopeID: source.forward.Service}}
	for _, lock := range locks {
		item.Claims = append(item.Claims, workexecution.Claim{ScopeID: lock.EnvironmentID})
	}
	if err := item.Validate(); err != nil {
		return zero, err
	}
	reservations, err := workqueue.PrepareAcceptedBackingTaskReservation(accepted, task, consumerScopes)
	if err != nil {
		return zero, err
	}
	defer keyvalue.ClearMutationValues(reservations.Mutations)
	retention, err := workqueue.PrepareBackingRollbackRetention(source.task, accepted, at)
	if err != nil {
		return zero, err
	}
	defer keyvalue.ClearMutationValues(retention.Mutations)
	guards := slices.Concat(source.guards, consumerGuards, host.Conditions)
	stored := storedPostgresRollback{TaskID: task.ID, WorkID: item.ID, Forward: source.attempt,
		Plan: source.plan, Progress: progress, Locks: locks, OwnerGuards: guards}
	stateKey, raw, err := encodePostgresRollbackAdmission(stored, approval, managed)
	if err != nil {
		return zero, err
	}
	defer clear(raw)
	state := workqueue.Change{Conditions: append(slices.Clone(guards),
		keyvalue.Condition{Key: postgresRollbackStateKey(item.ID)},
		keyvalue.Condition{Key: managedPostgresRollbackStateKey(item.ID)}),
		Mutations: []keyvalue.Mutation{{Type: keyvalue.MutationPut, Key: stateKey, Value: raw}}}
	joined, err := workqueue.JoinChanges(fences, reservations, retention, state)
	if err != nil {
		return zero, err
	}
	joined.Mutations = keyvalue.CloneMutations(joined.Mutations)
	return PreparedPostgresRollback{Task: task, Item: item, Authority: joined}, nil
}

// A logical replacement can exclude an entire Environment from current
// connections. Rollback must still acquire the exact former consumer scopes
// before the serving generation can change.
func (repository *Repository) readPostgresRollbackConsumers(ctx context.Context, planner *backupplanning.Planner,
	source postgresRollbackBasis,
) ([]backupplanning.InstanceRestoreConsumer, []keyvalue.Condition, error) {
	if source.forward.Operation == change.ReplaceWithDatabase {
		loaded, err := repository.load(ctx, source.attempt, source.revision)
		if err != nil {
			return nil, nil, err
		}
		approved, err := source.forward.Reference()
		if err != nil {
			return nil, nil, err
		}
		if loaded.state.Cutover.Plan != approved || loaded.view.Work.Task.Revision != source.task.Revision {
			return nil, nil, conflict("logical PostgreSQL rollback differs from the original consumer review")
		}
		inputs, guards, _, err := repository.readPostgresPublicationInputs(ctx, source.attempt, source.revision, loaded)
		if err != nil {
			return nil, nil, err
		}
		defer clearInterruptedPostgresServingInputs(inputs)
		if !matchesInstanceRestoreConsumerScope(loaded.view.Work.Item.Item, loaded.state, inputs) {
			return nil, nil, conflict("logical PostgreSQL rollback is missing a previously affected Environment")
		}
		return inputs.Access, guards, nil
	}
	consumers, err := planner.PrepareInstanceRestoreConsumers(ctx, source.forward.BackingProject, source.revision)
	if err != nil {
		return nil, nil, err
	}
	consumerRef, err := InstanceConsumerReference(source.forward.Consumers.ID, consumers.Consumers)
	if err != nil || consumerRef != source.forward.Consumers {
		return nil, nil, conflict("PostgreSQL rollback consumer authority changed after the forward restore")
	}
	return consumers.Consumers, consumers.Conditions, nil
}

func (repository *Repository) preparePostgresRollbackLocks(ctx context.Context, task workexecution.Task,
	scopes map[string]workexecution.Scope, revision int64, at time.Time,
) (workqueue.Change, []backupruntime.BackupOperationLockRecord, error) {
	environments := make([]string, 0, len(scopes))
	for id := range scopes {
		environments = append(environments, id)
	}
	slices.Sort(environments)
	operationID := ids.DeriveAt(ids.KindOperation, task.CreatedAt, task.ID, "backing-instance-rollback")
	locks := make([]backupruntime.BackupOperationLockRecord, 0, len(environments))
	var prepared workqueue.Change
	keep := false
	defer func() {
		if !keep {
			keyvalue.ClearMutationValues(prepared.Mutations)
		}
	}()
	for _, environment := range environments {
		fence, err := environmentfence.LoadOrdinary(ctx, repository.store, environment, revision)
		if err != nil {
			return workqueue.Change{}, nil, err
		}
		prepared.Conditions, err = environmentfence.AppendConditions(prepared.Conditions, fence)
		if err != nil {
			return workqueue.Change{}, nil, err
		}
		epoch, err := fence.EpochRewriteMutation()
		if err != nil {
			return workqueue.Change{}, nil, err
		}
		lock := backupruntime.BackupOperationLockRecord{EnvironmentID: environment, OperationID: operationID,
			TaskID: task.ID, Kind: backupruntime.BackupOperationBackingChange, CreatedAt: at, UpdatedAt: at}
		encoded, err := backupruntime.EncodeBackupOperationLockRecord(lock)
		if err != nil {
			return workqueue.Change{}, nil, err
		}
		prepared.Mutations = append(prepared.Mutations, epoch, keyvalue.Mutation{
			Type: keyvalue.MutationPut, Key: hierarchy.EnvironmentOperationLockKey(environment), Value: encoded,
		})
		locks = append(locks, lock)
	}
	keep = true
	return prepared, locks, nil
}
