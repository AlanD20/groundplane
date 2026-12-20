package backingservices

import (
	"context"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/agentregistration"
	native "github.com/AlanD20/groundplane/internal/infra/etcd/backingchange"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"github.com/AlanD20/groundplane/pkg/errs"
)

// ReconcileInterrupted accounts for an exact terminal serving receipt or an
// attempt without a grant. Intermediate physical effects keep their claims.
func (owner *InstanceRestoreWork) ReconcileInterrupted(ctx context.Context, view workqueue.ResumeView,
	authorization agentregistration.WorkAuthorization,
) error {
	guards, err := authorization.Conditions()
	if err != nil {
		return err
	}
	attempt, replacement := view.Attempt.Attempt, authorization.Identity()
	if view.CurrentExecutor || !view.ActiveAttempt || attempt.FinishedAt != nil ||
		replacement.HostID != attempt.Executor.HostID ||
		replacement.Generation <= attempt.Executor.Generation ||
		view.Work.Item.Item.Operation != workexecution.BackingChange {
		return errs.New(errs.KindStateConflict, "interrupted Backing Service work requires its replacement Agent")
	}
	if view.Work.Task.Task.Action == workexecution.ActionUpdate {
		return owner.reconcileInterruptedPostgresReplicationChange(ctx, view, authorization, guards)
	}
	if view.Work.Task.Task.Action == workexecution.ActionRollback {
		ref := backingChangeAttemptRef(attempt)
		mode, err := owner.changes.ReadPostgresRollbackMode(ctx, ref, view.Work.ReadRevision)
		if err != nil {
			return err
		}
		if view.Checkpoint.Record == nil {
			if mode == backingchange.Managed {
				return owner.changes.SettleManagedPostgresRollbackBeforeFenceActions(ctx, ref, view.Work.ReadRevision,
					replacement, guards, time.Now().UTC())
			}
			prepared, err := owner.changes.PreparePostgresRollbackInterruptedBeforeGrant(
				ctx,
				ref,
				view.Work.ReadRevision,
				replacement,
				time.Now().UTC(),
			)
			if err != nil {
				return err
			}
			_, err = owner.commitInstanceCheckpoint(
				ctx,
				prepared.Change,
				guards,
				view.Attempt.Revision,
				prepared.ReplayRevision,
			)
			return err
		}
		expected := uint64(6)
		if mode == backingchange.Managed {
			expected = 5
		}
		if view.Checkpoint.Record.Sequence != expected {
			return errs.New(
				errs.KindStateConflict,
				"interrupted PostgreSQL rollback still owns unresolved host effects",
			)
		}
		retained, err := authorization.ForReceipt(attempt.Executor)
		if err != nil {
			return err
		}
		result, err := retained.ReadResult(ctx, owner.queue, attempt.TaskID, attempt.WorkItemID, attempt.ID)
		if err != nil || result.Attempt.Attempt.FinishedAt != nil {
			return err
		}
		return owner.settlePostgresRollbackServing(ctx, retained, result, view.Checkpoint.Record.Evidence)
	}
	ref := backingChangeAttemptRef(attempt)
	snapshot, err := owner.changes.Read(ctx, ref, view.Work.ReadRevision)
	if err != nil {
		return err
	}
	receipts := snapshot.Cutover.Receipts
	if len(receipts) != 0 && snapshot.Cutover.Pending == nil &&
		receipts[len(receipts)-1].Effect.Step == backingchange.VerifyServing {
		retained, err := authorization.ForReceipt(attempt.Executor)
		if err != nil {
			return err
		}
		result, err := retained.ReadResult(ctx, owner.queue, attempt.TaskID, attempt.WorkItemID, attempt.ID)
		if err != nil {
			return err
		}
		if result.Attempt.Attempt.FinishedAt != nil {
			return nil
		}
		return owner.settleInstanceRestoreServing(ctx, retained, result, receipts[len(receipts)-1].Proof)
	}
	return owner.settleInterruptedBackingBeforeGrant(ctx, ref, view.Work.ReadRevision, replacement, guards)
}

func (owner *InstanceRestoreWork) reconcileInterruptedPostgresReplicationChange(
	ctx context.Context,
	view workqueue.ResumeView,
	authorization agentregistration.WorkAuthorization,
	session []keyvalue.Condition,
) error {
	replacement := authorization.Identity()
	ref := backingChangeAttemptRef(view.Attempt.Attempt)
	revision := view.Work.ReadRevision
	interruption, err := owner.changes.ReadPostgresReplicationInterruption(
		ctx,
		ref,
		revision,
		replacement,
		time.Now().UTC(),
	)
	if err != nil {
		return err
	}
	switch interruption.Phase {
	case native.PostgresReplicationInterruptedPublication:
		retained, err := authorization.ForReceipt(ref.Executor)
		if err != nil {
			return err
		}
		result, err := retained.ReadResult(ctx, owner.queue, ref.TaskID, ref.WorkID, ref.AttemptID)
		if err != nil || result.Attempt.Attempt.FinishedAt != nil {
			return err
		}
		return owner.settlePostgresReplicationChange(ctx, retained, result, interruption.ReceiptProof)
	case native.PostgresReplicationInterruptedBeforeGrant:
		guards, err := keyvalue.MergeExactGuards(interruption.Conditions, session)
		if err != nil {
			return err
		}
		return owner.settleInterruptedBackingBeforeGrant(ctx, ref, revision, replacement, guards)
	case native.PostgresReplicationInterruptedVerifyCandidate:
		prepared, eligible, err := owner.changes.PrepareInterruptedPostgresReplicationEmptyPreparation(
			ctx, ref, revision, replacement, time.Now().UTC(),
		)
		if err != nil {
			return err
		}
		if eligible {
			_, err := owner.commitInstanceCheckpoint(ctx, prepared, session, interruption.GrantRevision, 0)
			return err
		}
		return errs.New(
			errs.KindStateConflict,
			"Interrupted PostgreSQL runtime change still owns private preparation effects",
		)
	default:
		return errs.Newf(
			errs.KindStateConflict,
			"Interrupted PostgreSQL runtime change requires recovery of its %s checkpoint",
			interruption.Phase,
		)
	}
}

func (owner *InstanceRestoreWork) settleInterruptedBackingBeforeGrant(
	ctx context.Context,
	ref native.AttemptRef,
	revision int64,
	replacement workexecution.Identity,
	guards []keyvalue.Condition,
) error {
	change, err := owner.changes.PrepareInterruptedBeforeGrant(ctx, ref, revision, replacement, time.Now().UTC())
	if err != nil {
		return err
	}
	defer keyvalue.ClearMutationValues(change.Mutations)
	result, err := owner.queue.Commit(ctx, change, workqueue.Change{Conditions: guards})
	keyvalue.ClearValues(result.FailureReads)
	if err != nil {
		return err
	}
	if !result.Succeeded {
		return errs.New(errs.KindStateConflict, "interrupted Backing Service work changed before settlement")
	}
	return nil
}
