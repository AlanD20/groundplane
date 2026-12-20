package backingchange

import (
	"context"
	"slices"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/hierarchy"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/recordcodec"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

const managedPostgresRollbackInterruptedKind = "backing-change-managed-postgres-rollback-interrupted-before-fence-actions"

type managedPostgresRollbackReadOnlyRecord struct {
	Revision int64  `json:"revision"`
	SHA256   string `json:"sha256,omitempty"`
}

type managedPostgresRollbackInterrupted struct {
	Attempt        AttemptRef                            `json:"attempt"`
	Replacement    workexecution.Identity                `json:"replacement"`
	ExecutorRev    int64                                 `json:"executor_revision"`
	PublicationRev int64                                 `json:"publication_revision"`
	Approval       workexecution.Input                   `json:"approval"`
	Preflight      managedPostgresRollbackReadOnlyRecord `json:"preflight"`
	FenceGrant     managedPostgresRollbackReadOnlyRecord `json:"fence_grant"`
	Outcome        workexecution.Outcome                 `json:"outcome"`
	RecordedAt     time.Time                             `json:"recorded_at"`
}

func managedPostgresRollbackInterruptedPrefix(workID string) string {
	return managedPostgresRollbackStateKey(workID) + "/interrupted/"
}

func managedPostgresRollbackInterruptedKey(ref AttemptRef) string {
	return managedPostgresRollbackInterruptedPrefix(ref.WorkID) + ref.AttemptID
}

// SettleManagedPostgresRollbackBeforeFenceActions commits the exact proof that
// the interrupted attempt could not change either PostgreSQL runtime.
func (repository *Repository) SettleManagedPostgresRollbackBeforeFenceActions(
	ctx context.Context,
	ref AttemptRef,
	revision int64,
	replacement workexecution.Identity,
	session []keyvalue.Condition,
	at time.Time,
) error {
	prepared, err := repository.PrepareManagedPostgresRollbackInterruptedBeforeFenceActions(
		ctx,
		ref,
		revision,
		replacement,
		at,
	)
	if err != nil {
		return err
	}
	if prepared.ReplayRevision > 0 {
		// The exact terminal attempt and no-effect proof are already paired.
		return nil
	}
	committed, err := repository.commitPostgresServingPublication(ctx, prepared.Change, session)
	keyvalue.ClearValues(committed.FailureReads)
	if err != nil {
		return err
	}
	if !committed.Succeeded || committed.Revision <= revision {
		return conflict("Managed PostgreSQL rollback no-effect settlement changed before commit")
	}
	return nil
}

// PrepareManagedPostgresRollbackInterruptedBeforeFenceActions accounts for a
// replaced attempt that could only read preflight state or reserve the fence.
// The caller joins authenticated session guards before committing or acknowledging.
func (repository *Repository) PrepareManagedPostgresRollbackInterruptedBeforeFenceActions(
	ctx context.Context,
	ref AttemptRef,
	revision int64,
	replacement workexecution.Identity,
	at time.Time,
) (PreparedReceipt, error) {
	var zero PreparedReceipt
	if ctx == nil || repository == nil || ref.validate() != nil || revision <= 0 ||
		replacement.Validate() != nil || replacement.Executor != workexecution.Agent || replacement.HostID != ref.Executor.HostID ||
		replacement.Generation <= ref.Executor.Generation || !recordcodec.IsCanonicalUTC(at) {
		return zero, conflict(
			"Managed PostgreSQL rollback interruption requires its authenticated replacement Agent and fixed revision",
		)
	}
	view, err := repository.work.ReadResumeAt(ctx, ref.TaskID, ref.WorkID, ref.AttemptID, ref.Executor, revision)
	if err != nil {
		return zero, err
	}
	attempt := view.Attempt.Attempt
	if view.CurrentExecutor || view.ExecutorRevision <= 0 || view.Checkpoint.Record != nil ||
		view.Checkpoint.Revision != 0 ||
		attempt.Number != 1 ||
		attempt.Direction != workexecution.Forward {
		return zero, conflict(
			"Managed PostgreSQL rollback interruption has a live owner or may already have admitted effects",
		)
	}
	loaded, err := repository.readManagedPostgresRollbackZeroEffect(ctx, view.Work, ref.AttemptID)
	if err != nil {
		return zero, err
	}
	if attempt.Input != loaded.state.Approval {
		return zero, conflict("Managed PostgreSQL rollback interruption differs from its admitted attempt")
	}
	executorKey, proofKey := workqueue.ExecutorKey(ref.Executor), managedPostgresRollbackInterruptedKey(ref)
	rows, err := repository.readExact(ctx, revision, executorKey, proofKey)
	if err != nil {
		return zero, err
	}
	defer keyvalue.ClearValues(rows)
	executor := rows[0]
	if executor == nil || executor.Key != executorKey || executor.ModRevision != view.ExecutorRevision {
		return zero, conflict("Managed PostgreSQL rollback replacement executor changed")
	}
	owner, err := workqueue.DecodeExecutor(executor.Value)
	if err != nil || owner.Identity != replacement {
		return zero, conflict("Managed PostgreSQL rollback replacement no longer owns the host executor")
	}
	guards := append(loaded.guards, keyvalue.Condition{Key: executorKey, ModRevision: executor.ModRevision},
		keyvalue.Condition{Key: workqueue.AttemptKey(ref.AttemptID), ModRevision: view.Attempt.Revision})
	if attempt.FinishedAt != nil {
		saved, err := verifyManagedPostgresRollbackInterrupted(ref, view, loaded, rows[1])
		if err != nil {
			return zero, err
		}
		if saved.Replacement != replacement || executor.ModRevision < saved.ExecutorRev || at.Before(saved.RecordedAt) {
			return zero, conflict("Managed PostgreSQL rollback interruption replay differs from its stored replacement")
		}
		return PreparedReceipt{Change: workqueue.Change{Conditions: append(
			guards,
			keyvalue.Condition{
				Key:         proofKey,
				ModRevision: rows[1].ModRevision,
			},
		)}, ReplayRevision: rows[1].ModRevision}, nil
	}
	if rows[1] != nil {
		return zero, conflict("Managed PostgreSQL rollback interruption already has an unpaired terminal record")
	}
	completion, err := repository.work.ReadBackingChangeBeforeEffectsAt(ctx, view)
	if err != nil {
		return zero, err
	}
	ownership, err := repository.readPostgresRollbackOwnerGuards(
		ctx,
		view,
		loaded.state.storedPostgresRollback,
		loaded.revision,
	)
	if err != nil {
		return zero, err
	}
	if err := repository.verifyManagedPostgresRollbackReadOnlyHistory(ctx, ref, view, loaded, at); err != nil {
		return zero, err
	}
	return repository.prepareManagedPostgresRollbackInterrupted(ctx, ref, view, loaded, completion, replacement, at,
		slices.Concat(guards, ownership, []keyvalue.Condition{{Key: proofKey}}))
}

func (repository *Repository) prepareManagedPostgresRollbackInterrupted(
	ctx context.Context,
	ref AttemptRef,
	view workqueue.ResumeView,
	loaded managedPostgresRollbackZeroEffect,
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
	record := managedPostgresRollbackInterrupted{
		Attempt:        ref,
		Replacement:    replacement,
		ExecutorRev:    view.ExecutorRevision,
		PublicationRev: loaded.revision,
		Approval:       loaded.state.Approval,
		Preflight:      loaded.preflight,
		FenceGrant:     loaded.fenceGrant,
		Outcome:        outcome,
		RecordedAt:     at,
	}
	proof, err := encode(managedPostgresRollbackInterruptedKind, record)
	if err != nil {
		return zero, err
	}
	defer clear(proof)
	completion.At = at
	completion.Result = workexecution.Completion{
		Outcome:        outcome,
		Evidence:       evidence(proof, record.Approval),
		EffectsSettled: true,
	}
	settled, err := workqueue.PrepareCompletion(completion)
	if err != nil {
		return zero, err
	}
	defer keyvalue.ClearMutationValues(settled.Mutations)
	for _, lock := range loaded.state.Locks {
		guards = append(
			guards,
			keyvalue.Condition{
				Key:         hierarchy.EnvironmentMutationEpochKey(lock.EnvironmentID),
				ModRevision: loaded.revision,
			},
		)
	}
	locks, err := repository.prepareOwnedLockReleaseWithin(ctx, snapshot{view: view,
		state: storedState{Locks: loaded.state.Locks}, stateRevision: loaded.revision}, guards,
		keyvalue.MaximumDirectPostgresRestoreOperationsPerArm)
	if err != nil {
		return zero, err
	}
	defer keyvalue.ClearMutationValues(locks.Mutations)
	prepared, err := workqueue.JoinChanges(settled, locks, workqueue.Change{Mutations: []keyvalue.Mutation{{
		Type: keyvalue.MutationPut, Key: managedPostgresRollbackInterruptedKey(ref), Value: proof,
	}}})
	if err != nil {
		return zero, err
	}
	prepared.Mutations = keyvalue.CloneMutations(prepared.Mutations)
	return PreparedReceipt{Change: prepared}, nil
}

type managedPostgresRollbackZeroEffect struct {
	state      storedManagedPostgresRollback
	revision   int64
	guards     []keyvalue.Condition
	preflight  managedPostgresRollbackReadOnlyRecord
	fenceGrant managedPostgresRollbackReadOnlyRecord
}

func (repository *Repository) readManagedPostgresRollbackZeroEffect(ctx context.Context, view workqueue.View,
	attemptID string,
) (managedPostgresRollbackZeroEffect, error) {
	const authorityRows = 3
	var zero managedPostgresRollbackZeroEffect
	task, item := view.Task.Task, view.Item.Item
	workID := item.ID
	stateKey := managedPostgresRollbackStateKey(workID)
	keys := []string{
		stateKey,
		managedPostgresRollbackPreflightKey(workID),
		managedPostgresRollbackFenceGrantKey(workID),
	}
	keys = append(keys, managedPostgresRollbackEffectKeys(workID)...)
	if attemptID != "" {
		keys = append(keys, workqueue.CheckpointKey(attemptID))
	}
	rows, err := repository.readExact(ctx, view.ReadRevision, keys...)
	if err != nil {
		return zero, err
	}
	defer keyvalue.ClearValues(rows)
	state, err := decode[storedManagedPostgresRollback](
		managedPostgresRollbackStateKind,
		rows[0],
		stateKey,
		view.ReadRevision,
	)
	if err != nil {
		return zero, err
	}
	publication := rows[0].ModRevision
	topology := state.Authority.Current
	plan, planErr := state.Plan.Reference()
	if rows[0].Version != 1 || state.TaskID != task.ID || state.WorkID != workID ||
		task.Action != workexecution.ActionRollback || task.Actor != workexecution.OperatorActor ||
		task.Scope != (workexecution.Scope{ProjectID: topology.Primary.ProjectID, EnvironmentID: topology.Primary.EnvironmentID}) ||
		task.TargetID != task.Scope.ProjectID || !task.PublicationComplete || task.ExpectedItems != 1 ||
		state.Forward.validate() != nil || state.Forward.TaskID == task.ID || state.Forward.Executor.HostID != topology.HostID ||
		item.Operation != workexecution.BackingChange || item.Placement != (workexecution.Placement{Executor: workexecution.Agent, HostID: topology.HostID}) ||
		item.TaskID != task.ID || item.TargetID != topology.ServiceID ||
		item.ID != ids.DeriveAt(
			ids.KindWorkItem,
			task.CreatedAt,
			task.ID,
			workqueue.BackingInstanceRollbackPreparationKind,
		) ||
		item.Input == nil || *item.Input != state.Approval || task.Intent != state.Approval || state.Approval.Validate() != nil ||
		planErr != nil || state.Approval.ID != plan.ID || state.Progress.Plan != plan || state.Authority.Plan != plan ||
		state.Plan.Mode != change.Managed || state.Progress.Pending != nil || len(state.Progress.Receipts) != 0 ||
		state.Progress.Validate(
			state.Plan,
		) != nil || validateLocks(task.ID, task.Scope.EnvironmentID, state.Locks) != nil ||
		len(state.OwnerGuards) == 0 || !rollbackClaimsMatch(item, state.storedPostgresRollback, item.TargetID) {
		return zero, conflict(
			"Managed PostgreSQL rollback no-effect settlement requires its exact unchanged initial authority",
		)
	}
	if attemptID == "" && (rows[1] != nil || rows[2] != nil) || rows[2] != nil && rows[1] == nil {
		return zero, conflict(
			"Managed PostgreSQL rollback has read-only records without their native attempt or preflight",
		)
	}
	guards := []keyvalue.Condition{{Key: stateKey, ModRevision: publication},
		{
			Key:         workqueue.TaskKey(task.ID),
			ModRevision: view.Task.Revision,
		}, {Key: workqueue.ItemKey(workID), ModRevision: view.Item.Revision},
		{
			Key:    stateKey + "/fence-current-action/",
			Prefix: true,
		}, {Key: postgresRollbackStateKey(workID) + "/", Prefix: true}}
	for index, row := range rows[authorityRows:] {
		if row != nil {
			return zero, conflict(
				"Managed PostgreSQL rollback effect authority or checkpoint exists and requires reconciliation",
			)
		}
		guards = append(guards, keyvalue.Condition{Key: keys[authorityRows+index]})
	}
	preflight, err := captureManagedPostgresRollbackReadOnlyRecord(rows[1], keys[1], publication, state.Approval)
	if err != nil {
		return zero, err
	}
	grant, err := captureManagedPostgresRollbackReadOnlyRecord(rows[2], keys[2], preflight.Revision, state.Approval)
	if err != nil {
		return zero, err
	}
	guards = append(
		guards,
		keyvalue.Condition{Key: keys[1], ModRevision: preflight.Revision},
		keyvalue.Condition{Key: keys[2], ModRevision: grant.Revision},
	)
	return managedPostgresRollbackZeroEffect{
		state:      state,
		revision:   publication,
		guards:     guards,
		preflight:  preflight,
		fenceGrant: grant,
	}, nil
}

func managedPostgresRollbackEffectKeys(workID string) []string {
	return []string{postgresRollbackStateKey(workID),
		managedPostgresRollbackFenceActionKey(workID, PostgresFenceDisableRestart),
		managedPostgresRollbackFenceActionKey(workID, PostgresFenceRequestShutdown),
		managedPostgresRollbackFencedKey(workID), managedPostgresRollbackOriginalKey(workID),
		managedPostgresRollbackEnableKey(workID), managedPostgresRollbackStartedKey(workID),
		managedPostgresRollbackSwitchKey(
			workID,
		), managedPostgresRollbackSwitchDispatchKey(workID), managedPostgresRollbackSwitchedKey(workID),
		managedPostgresRollbackServingGrantKey(workID), managedPostgresRollbackServingDispatchKey(workID),
		managedPostgresRollbackServingKey(workID), managedPostgresRollbackPublicationKey(workID)}
}

func captureManagedPostgresRollbackReadOnlyRecord(
	row *keyvalue.KeyValue,
	key string,
	after int64,
	approval workexecution.Input,
) (
	managedPostgresRollbackReadOnlyRecord, error,
) {
	if row == nil {
		return managedPostgresRollbackReadOnlyRecord{}, nil
	}
	if row.Key != key || row.Version != 1 || row.ModRevision <= after {
		return managedPostgresRollbackReadOnlyRecord{}, conflict(
			"Managed PostgreSQL rollback read-only record is outside its original immutable sequence",
		)
	}
	return managedPostgresRollbackReadOnlyRecord{
		Revision: row.ModRevision,
		SHA256:   evidence(row.Value, approval).SHA256,
	}, nil
}
