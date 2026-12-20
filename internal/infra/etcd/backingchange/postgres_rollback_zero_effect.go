package backingchange

import (
	"context"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/backupruntime"
	"github.com/AlanD20/groundplane/internal/infra/etcd/hierarchy"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

const postgresRollbackInterruptedKind = "backing-change-postgres-rollback-interrupted-before-grant"

type postgresRollbackInterrupted struct {
	Attempt        AttemptRef             `json:"attempt"`
	Replacement    workexecution.Identity `json:"replacement"`
	ExecutorRev    int64                  `json:"executor_revision"`
	PublicationRev int64                  `json:"publication_revision"`
	Plan           workexecution.Input    `json:"plan"`
	Outcome        workexecution.Outcome  `json:"outcome"`
	RecordedAt     time.Time              `json:"recorded_at"`
}

func postgresRollbackInterruptedPrefix(workID string) string {
	return postgresRollbackStateKey(workID) + "/interrupted/"
}

func postgresRollbackInterruptedKey(ref AttemptRef) string {
	return postgresRollbackInterruptedPrefix(ref.WorkID) + ref.AttemptID
}

// PreparePostgresRollbackInterruptedBeforeGrant accounts for an original
// assignment replaced on the same host before receiving any physical effect
// authority. The caller must join the replacement's authenticated session
// guards, including when confirming an exact inspection-only replay.
func (repository *Repository) PreparePostgresRollbackInterruptedBeforeGrant(
	ctx context.Context,
	ref AttemptRef,
	revision int64,
	replacement workexecution.Identity,
	at time.Time,
) (PreparedReceipt, error) {
	var zero PreparedReceipt
	if ctx == nil || repository == nil || ref.validate() != nil || revision <= 0 ||
		replacement.Validate() != nil || replacement.Executor != workexecution.Agent || replacement.HostID != ref.Executor.HostID ||
		replacement.Generation <= ref.Executor.Generation || !backupruntime.ValidBackupRuntimeInstant(at) {
		return zero, conflict(
			"PostgreSQL rollback interruption requires its authenticated replacement Agent and fixed revision",
		)
	}
	view, err := repository.work.ReadResumeAt(ctx, ref.TaskID, ref.WorkID, ref.AttemptID, ref.Executor, revision)
	if err != nil {
		return zero, err
	}
	loaded, err := repository.readPostgresRollbackZeroEffect(ctx, view.Work, ref.AttemptID)
	if err != nil {
		return zero, err
	}
	if view.CurrentExecutor || view.ExecutorRevision <= 0 || view.Checkpoint.Record != nil ||
		view.Checkpoint.Revision != 0 ||
		view.Attempt.Attempt.Number != 1 ||
		view.Attempt.Attempt.Input != loaded.state.Progress.Plan {
		return zero, conflict(
			"PostgreSQL rollback interruption has a live owner or may already have authorized effects",
		)
	}
	executorKey, proofKey := workqueue.ExecutorKey(ref.Executor), postgresRollbackInterruptedKey(ref)
	values, err := repository.readExact(ctx, revision, executorKey, proofKey)
	if err != nil {
		return zero, err
	}
	defer keyvalue.ClearValues(values)
	executor := values[0]
	if executor == nil || executor.Key != executorKey || executor.ModRevision != view.ExecutorRevision {
		return zero, conflict("PostgreSQL rollback replacement executor changed")
	}
	owner, err := workqueue.DecodeExecutor(executor.Value)
	if err != nil || owner.Identity != replacement {
		return zero, conflict("PostgreSQL rollback replacement no longer owns the host executor")
	}
	guards := append(loaded.guards, keyvalue.Condition{Key: executorKey, ModRevision: executor.ModRevision},
		keyvalue.Condition{Key: workqueue.AttemptKey(ref.AttemptID), ModRevision: view.Attempt.Revision})
	if view.Attempt.Attempt.FinishedAt != nil {
		saved, err := verifyPostgresRollbackInterrupted(ref, view, loaded, values[1])
		if err != nil {
			return zero, err
		}
		if saved.Replacement != replacement || at.Before(saved.RecordedAt) {
			return zero, conflict("PostgreSQL rollback interruption replay differs from its stored replacement")
		}
		return PreparedReceipt{Change: workqueue.Change{Conditions: append(
			guards,
			keyvalue.Condition{
				Key:         proofKey,
				ModRevision: values[1].ModRevision,
			},
		)}, ReplayRevision: values[1].ModRevision}, nil
	}
	if values[1] != nil {
		return zero, conflict("PostgreSQL rollback interruption already has an unpaired terminal record")
	}
	completion, err := repository.work.ReadBackingChangeBeforeEffectsAt(ctx, view)
	if err != nil {
		return zero, err
	}
	return repository.preparePostgresRollbackInterrupted(ctx, ref, view, loaded, completion, replacement, at,
		append(guards, keyvalue.Condition{Key: proofKey}))
}

func (repository *Repository) preparePostgresRollbackInterrupted(
	ctx context.Context,
	ref AttemptRef,
	view workqueue.ResumeView,
	loaded postgresRollbackZeroEffect,
	completion workqueue.Completion,
	replacement workexecution.Identity,
	at time.Time,
	guards []keyvalue.Condition,
) (PreparedReceipt, error) {
	var zero PreparedReceipt
	outcome := workexecution.Failed
	if view.Work.Task.Task.Stop != nil {
		outcome = view.Work.Task.Task.Stop.Outcome
	} else if view.Work.Item.Item.ForwardRevoked {
		outcome = workexecution.Superseded
	}
	proof, err := encode(
		postgresRollbackInterruptedKind,
		postgresRollbackInterrupted{Attempt: ref, Replacement: replacement,
			ExecutorRev: view.ExecutorRevision, PublicationRev: loaded.revision, Plan: loaded.state.Progress.Plan, Outcome: outcome, RecordedAt: at},
	)
	if err != nil {
		return zero, err
	}
	defer clear(proof)
	completion.At = at
	completion.Result = workexecution.Completion{
		Outcome:        outcome,
		Evidence:       evidence(proof, loaded.state.Progress.Plan),
		EffectsSettled: true,
	}
	settled, err := workqueue.PrepareCompletion(completion)
	if err != nil {
		return zero, err
	}
	defer keyvalue.ClearMutationValues(settled.Mutations)
	locks, err := repository.releasePostgresRollbackZeroEffectLocks(ctx, view.Work, loaded, guards)
	if err != nil {
		return zero, err
	}
	defer keyvalue.ClearMutationValues(locks.Mutations)
	change, err := workqueue.JoinChanges(settled, locks, workqueue.Change{Mutations: []keyvalue.Mutation{{
		Type: keyvalue.MutationPut, Key: postgresRollbackInterruptedKey(ref), Value: proof,
	}}})
	if err != nil {
		return zero, err
	}
	if err := backupruntime.ValidateBackupRuntimeTransactionBounds(change.Conditions, change.Mutations); err != nil {
		return zero, err
	}
	change.Mutations = keyvalue.CloneMutations(change.Mutations)
	return PreparedReceipt{Change: change}, nil
}

type postgresRollbackZeroEffect struct {
	state    storedPostgresRollback
	revision int64
	guards   []keyvalue.Condition
}

func (repository *Repository) readPostgresRollbackZeroEffect(
	ctx context.Context,
	view workqueue.View,
	attemptID string,
) (postgresRollbackZeroEffect, error) {
	var zero postgresRollbackZeroEffect
	task, item := view.Task.Task, view.Item.Item
	workID := item.ID
	stateKey := postgresRollbackStateKey(workID)
	keys := []string{
		stateKey,
		postgresRollbackFenceGrantKey(workID),
		postgresRollbackFenceActionKey(workID, PostgresFenceDisableRestart),
		postgresRollbackFenceActionKey(workID, PostgresFenceRequestShutdown),
		postgresRollbackFenceReceiptKey(workID),
		postgresRollbackOriginalKey(
			workID,
		),
		postgresRollbackEnableOriginalKey(workID),
		postgresRollbackOriginalStartedKey(workID),
		postgresRollbackOriginalEndpointKey(
			workID,
		),
		postgresRollbackOriginalServingKey(workID),
		postgresRollbackPublicationKey(workID),
	}
	if attemptID != "" {
		keys = append(keys, workqueue.CheckpointKey(attemptID))
	}
	values, err := repository.readExact(ctx, view.ReadRevision, keys...)
	if err != nil {
		return zero, err
	}
	defer keyvalue.ClearValues(values)
	state, err := decode[storedPostgresRollback](postgresRollbackStateKind, values[0], stateKey, view.ReadRevision)
	if err != nil || values[0].Version != 1 || state.TaskID != task.ID || state.WorkID != workID ||
		task.Action != workexecution.ActionRollback || task.Actor != workexecution.OperatorActor ||
		task.Scope.TenantID != "" || task.Scope.ProjectID != task.TargetID || !task.PublicationComplete || task.ExpectedItems != 1 ||
		state.Forward.validate() != nil || state.Forward.TaskID == task.ID || state.Forward.Executor.HostID != item.Placement.HostID ||
		item.Operation != workexecution.BackingChange || item.Placement.Executor != workexecution.Agent || item.TaskID != task.ID ||
		item.ID != ids.DeriveAt(ids.KindWorkItem, task.CreatedAt, task.ID, "backing-instance-rollback") ||
		item.Input == nil || *item.Input != state.Progress.Plan || task.Intent != state.Progress.Plan ||
		state.Plan.Mode != change.Direct || state.Progress.Pending != nil || len(state.Progress.Receipts) != 0 ||
		state.Progress.Validate(
			state.Plan,
		) != nil || validateLocks(task.ID, task.Scope.EnvironmentID, state.Locks) != nil ||
		len(state.OwnerGuards) == 0 || !rollbackClaimsMatch(item, state, item.TargetID) {
		return zero, conflict("PostgreSQL rollback no-effect settlement requires its exact unchanged initial authority")
	}
	guards := []keyvalue.Condition{{Key: stateKey, ModRevision: values[0].ModRevision},
		{
			Key:         workqueue.TaskKey(task.ID),
			ModRevision: view.Task.Revision,
		}, {Key: workqueue.ItemKey(workID), ModRevision: view.Item.Revision}}
	for i, value := range values[1:] {
		if value != nil {
			return zero, conflict(
				"PostgreSQL rollback effect authority or checkpoint exists and requires reconciliation",
			)
		}
		guards = append(guards, keyvalue.Condition{Key: keys[i+1]})
	}
	return postgresRollbackZeroEffect{state: state, revision: values[0].ModRevision, guards: guards}, nil
}

func (repository *Repository) releasePostgresRollbackZeroEffectLocks(ctx context.Context, view workqueue.View,
	loaded postgresRollbackZeroEffect, guards []keyvalue.Condition,
) (workqueue.Change, error) {
	for _, lock := range loaded.state.Locks {
		guards = append(
			guards,
			keyvalue.Condition{
				Key:         hierarchy.EnvironmentMutationEpochKey(lock.EnvironmentID),
				ModRevision: loaded.revision,
			},
		)
	}
	return repository.prepareOwnedLockRelease(ctx, snapshot{view: workqueue.ResumeView{Work: view},
		state: storedState{Locks: loaded.state.Locks}, stateRevision: loaded.revision}, guards)
}

func verifyPostgresRollbackInterrupted(
	ref AttemptRef,
	view workqueue.ResumeView,
	loaded postgresRollbackZeroEffect,
	value *keyvalue.KeyValue,
) (postgresRollbackInterrupted, error) {
	var zero postgresRollbackInterrupted
	saved, err := decode[postgresRollbackInterrupted](
		postgresRollbackInterruptedKind,
		value,
		postgresRollbackInterruptedKey(ref),
		view.Work.ReadRevision,
	)
	attempt, item := view.Attempt.Attempt, view.Work.Item.Item
	if err != nil || value.Version != 1 || value.ModRevision != view.Attempt.Revision ||
		value.ModRevision != view.Work.Item.Revision ||
		value.ModRevision <= loaded.revision ||
		saved.Attempt != ref ||
		saved.PublicationRev != loaded.revision ||
		saved.ExecutorRev <= 0 ||
		saved.ExecutorRev >= value.ModRevision ||
		saved.Replacement.Validate() != nil ||
		saved.Replacement.Executor != workexecution.Agent ||
		saved.Replacement.HostID != ref.Executor.HostID ||
		saved.Replacement.Generation <= ref.Executor.Generation ||
		saved.Plan != loaded.state.Progress.Plan ||
		!validRollbackZeroEffectOutcome(saved.Outcome) ||
		saved.Outcome != attempt.Outcome ||
		saved.Outcome != item.Outcome ||
		view.ActiveAttempt ||
		item.Phase != workexecution.Settled ||
		item.Cleanup != workexecution.CleanupNone ||
		attempt.Direction != workexecution.Forward ||
		attempt.Number != 1 ||
		item.AttemptNumber != 1 ||
		attempt.FinishedAt == nil ||
		!saved.RecordedAt.Equal(*attempt.FinishedAt) ||
		!backupruntime.ValidBackupRuntimeInstant(saved.RecordedAt) ||
		attempt.Result == nil ||
		item.Result == nil ||
		*attempt.Result != *item.Result ||
		*attempt.Result != evidence(value.Value, saved.Plan) {
		return zero, conflict("PostgreSQL rollback terminal interruption has no exact zero-effect proof")
	}
	return saved, nil
}

func validRollbackZeroEffectOutcome(outcome workexecution.Outcome) bool {
	return outcome == workexecution.Failed || outcome == workexecution.Cancelled || outcome == workexecution.Superseded
}
