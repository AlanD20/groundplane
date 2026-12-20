package backingchange

import (
	"context"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/backupruntime"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

// PreparePostgresRollbackNoEffectTaskFinish joins zero-effect evidence and
// paired pin release to the generic unsuccessful Task and replay settlement.
func (repository *Repository) PreparePostgresRollbackNoEffectTaskFinish(ctx context.Context,
	finished workqueue.FinishedWork,
) (workqueue.Change, error) {
	var zero workqueue.Change
	if ctx == nil || repository == nil || len(finished.Items) != 1 || finished.ReadRevision <= 0 ||
		finished.Task.Task.FinishedAt != nil || finished.Task.Task.CollectionStartedAt != nil ||
		finished.Task.Revision <= 0 || !finished.Task.Task.PublicationComplete {
		return zero, conflict("PostgreSQL rollback no-effect completion requires one unfinished aggregate")
	}
	item := finished.Items[0]
	mode, err := repository.readPostgresRollbackModeForWork(ctx, item.Item.ID, finished.ReadRevision)
	if err != nil {
		return zero, err
	}
	if mode == change.Managed {
		return repository.PrepareManagedPostgresRollbackNoEffectTaskFinish(ctx, finished)
	}
	view, err := repository.work.ReadWork(ctx, finished.Task.Task.ID, item.Item.ID, finished.ReadRevision)
	if err != nil {
		return zero, err
	}
	if view.Task.Revision != finished.Task.Revision || view.Item.Revision != item.Revision ||
		view.Item.Item.Phase != workexecution.Settled || view.Item.Item.Cleanup != workexecution.CleanupNone ||
		view.Item.Item.Result == nil || view.Item.Item.ActiveAttemptID != "" || !validRollbackZeroEffectOutcome(view.Item.Item.Outcome) {
		return zero, conflict("PostgreSQL rollback no-effect completion differs from its settled native work")
	}
	loaded, effects, err := repository.preparePostgresRollbackZeroEffectFinish(ctx, view)
	if err != nil {
		return zero, err
	}
	defer keyvalue.ClearMutationValues(effects.Mutations)
	joined, err := repository.work.PrepareBackingRollbackNoEffectRetentionRelease(
		ctx,
		view.Task,
		loaded.state.Forward.TaskID,
		view.ReadRevision,
		effects,
	)
	if err != nil {
		return zero, err
	}
	if err := backupruntime.ValidateBackupRuntimeTransactionBounds(joined.Conditions, joined.Mutations); err != nil {
		return zero, err
	}
	joined.Mutations = keyvalue.CloneMutations(joined.Mutations)
	return joined, nil
}

func (repository *Repository) preparePostgresRollbackZeroEffectFinish(ctx context.Context, view workqueue.View,
) (postgresRollbackZeroEffect, workqueue.Change, error) {
	var zero postgresRollbackZeroEffect
	item := view.Item.Item
	if item.AttemptNumber == 0 {
		revoked, err := repository.work.UnassignedRevocationConditions(ctx, view)
		if err != nil {
			return zero, workqueue.Change{}, err
		}
		loaded, err := repository.readPostgresRollbackZeroEffect(ctx, view, "")
		if err != nil {
			return zero, workqueue.Change{}, err
		}
		guards := append(
			append(loaded.guards, revoked...),
			keyvalue.Condition{Key: postgresRollbackInterruptedPrefix(item.ID), Prefix: true},
		)
		released, err := repository.releasePostgresRollbackZeroEffectLocks(ctx, view, loaded, guards)
		return loaded, released, err
	}
	_, indexed, err := repository.work.ReadAttempt(ctx, item.TaskID, item.ID, item.AttemptNumber, view.ReadRevision)
	if err != nil {
		return zero, workqueue.Change{}, err
	}
	attempt := indexed.Attempt
	ref := AttemptRef{TaskID: item.TaskID, WorkID: item.ID, AttemptID: attempt.ID, Executor: attempt.Executor}
	resume, err := repository.work.ReadResumeAt(
		ctx,
		ref.TaskID,
		ref.WorkID,
		ref.AttemptID,
		ref.Executor,
		view.ReadRevision,
	)
	if err != nil {
		return zero, workqueue.Change{}, err
	}
	loaded, err := repository.readPostgresRollbackZeroEffect(ctx, view, ref.AttemptID)
	if err != nil {
		return zero, workqueue.Change{}, err
	}
	proofKey := postgresRollbackInterruptedKey(ref)
	values, err := repository.readExact(ctx, view.ReadRevision, proofKey)
	if err != nil {
		return zero, workqueue.Change{}, err
	}
	defer keyvalue.ClearValues(values)
	if _, err := verifyPostgresRollbackInterrupted(ref, resume, loaded, values[0]); err != nil {
		return zero, workqueue.Change{}, err
	}
	return loaded, workqueue.Change{Conditions: append(loaded.guards,
		keyvalue.Condition{Key: proofKey, ModRevision: values[0].ModRevision},
		keyvalue.Condition{Key: workqueue.AttemptKey(ref.AttemptID), ModRevision: indexed.Revision})}, nil
}
