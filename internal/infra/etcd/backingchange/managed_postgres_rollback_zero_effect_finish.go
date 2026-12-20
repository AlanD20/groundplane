package backingchange

import (
	"context"
	"slices"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/backupruntime"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/recordcodec"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

func (repository *Repository) verifyManagedPostgresRollbackReadOnlyHistory(
	ctx context.Context,
	ref AttemptRef,
	view workqueue.ResumeView,
	loaded managedPostgresRollbackZeroEffect,
	at time.Time,
) error {
	state, revision := loaded.state, view.Work.ReadRevision
	source, err := repository.readManagedPostgresRollback(ctx, state.Forward, revision, state.Plan.Request.ID,
		state.Plan.Request.DiscardCandidateWrites)
	if err != nil {
		return err
	}
	defer clearManagedPostgresRollbackSource(&source)
	if source.Plan != state.Plan || source.Approval != state.Approval || source.Authority != state.Authority {
		return conflict("Managed PostgreSQL rollback no longer has the reviewed original and serving primary")
	}
	if loaded.preflight.Revision == 0 {
		return nil
	}
	preflightKey, grantKey := managedPostgresRollbackPreflightKey(
		ref.WorkID,
	), managedPostgresRollbackFenceGrantKey(
		ref.WorkID,
	)
	rows, err := repository.readExact(ctx, revision, preflightKey, grantKey)
	if err != nil {
		return err
	}
	defer keyvalue.ClearValues(rows)
	for index, expected := range []managedPostgresRollbackReadOnlyRecord{loaded.preflight, loaded.fenceGrant} {
		key := preflightKey
		if index == 1 {
			key = grantKey
		}
		captured, err := captureManagedPostgresRollbackReadOnlyRecord(rows[index], key, loaded.revision, state.Approval)
		if err != nil || captured != expected {
			return conflict("Managed PostgreSQL rollback read-only history changed")
		}
	}
	bound := managedPostgresRollbackAssignment{
		view:          view,
		source:        source,
		progress:      state.Progress,
		stateRevision: loaded.revision,
	}
	preflight, err := openManagedPostgresRollbackPreflight(
		rows[0],
		preflightKey,
		revision,
		ref,
		bound,
		bound.delivery(),
	)
	if err != nil || at.Before(preflight.RecordedAt) {
		return conflict("Managed PostgreSQL rollback interrupted preflight has different recorded authority")
	}
	if loaded.fenceGrant.Revision == 0 {
		return nil
	}
	reservation, err := decode[storedManagedPostgresRollbackFenceGrant](
		managedPostgresRollbackFenceGrantKind,
		rows[1],
		grantKey,
		revision,
	)
	pending, progressErr := state.Progress.Begin(state.Plan)
	if err != nil || progressErr != nil || pending.Pending == nil || pending.Pending.Step != change.FenceCurrent ||
		reservation.Attempt != ref || reservation.Effect != *pending.Pending || reservation.PreflightRevision != loaded.preflight.Revision ||
		reservation.PreflightProof != preflight.Proof || !recordcodec.IsCanonicalUTC(reservation.RecordedAt) ||
		reservation.RecordedAt.Before(preflight.RecordedAt) || reservation.RecordedAt.After(at) ||
		!reservation.RecordedAt.Before(
			view.Attempt.Attempt.Deadline,
		) || !reservation.RecordedAt.Before(view.Work.Task.Task.Deadline) ||
		reservation.RecordedAt.Sub(preflight.Observation.ObservedAt) > postgresRollbackPreflightAge {
		return conflict(
			"Managed PostgreSQL rollback interrupted fence reservation differs from its exact read-only preflight",
		)
	}
	return nil
}

func verifyManagedPostgresRollbackInterrupted(
	ref AttemptRef,
	view workqueue.ResumeView,
	loaded managedPostgresRollbackZeroEffect,
	row *keyvalue.KeyValue,
) (managedPostgresRollbackInterrupted, error) {
	var zero managedPostgresRollbackInterrupted
	saved, err := decode[managedPostgresRollbackInterrupted](managedPostgresRollbackInterruptedKind, row,
		managedPostgresRollbackInterruptedKey(ref), view.Work.ReadRevision)
	attempt, item := view.Attempt.Attempt, view.Work.Item.Item
	if err != nil || row.Version != 1 || row.ModRevision != view.Attempt.Revision ||
		row.ModRevision != view.Work.Item.Revision ||
		row.ModRevision <= loaded.revision ||
		saved.Attempt != ref ||
		saved.PublicationRev != loaded.revision ||
		saved.ExecutorRev <= 0 ||
		saved.ExecutorRev >= row.ModRevision ||
		saved.Replacement.Validate() != nil ||
		saved.Replacement.Executor != workexecution.Agent ||
		saved.Replacement.HostID != ref.Executor.HostID ||
		saved.Replacement.Generation <= ref.Executor.Generation ||
		saved.Approval != loaded.state.Approval ||
		saved.Preflight != loaded.preflight ||
		saved.FenceGrant != loaded.fenceGrant ||
		saved.Preflight.Revision >= row.ModRevision ||
		saved.FenceGrant.Revision >= row.ModRevision ||
		!validRollbackZeroEffectOutcome(saved.Outcome) ||
		saved.Outcome != attempt.Outcome ||
		saved.Outcome != item.Outcome ||
		view.ActiveAttempt ||
		item.Phase != workexecution.Settled ||
		item.Cleanup != workexecution.CleanupNone ||
		view.Checkpoint.Record != nil ||
		view.Checkpoint.Revision != 0 ||
		attempt.Input != saved.Approval ||
		attempt.Direction != workexecution.Forward ||
		attempt.Number != 1 ||
		item.AttemptNumber != 1 ||
		attempt.FinishedAt == nil ||
		!saved.RecordedAt.Equal(*attempt.FinishedAt) ||
		!recordcodec.IsCanonicalUTC(saved.RecordedAt) ||
		attempt.Result == nil ||
		item.Result == nil ||
		*attempt.Result != *item.Result ||
		*attempt.Result != evidence(row.Value, saved.Approval) {
		return zero, conflict("Managed PostgreSQL rollback terminal interruption has no exact zero-effect proof")
	}
	return saved, nil
}

// PrepareManagedPostgresRollbackNoEffectTaskFinish requires the exact native
// no-effect witness or a provably unassigned revocation before releasing the
// paired source Task retention. It joins the public Task finish transaction.
func (repository *Repository) PrepareManagedPostgresRollbackNoEffectTaskFinish(ctx context.Context,
	finished workqueue.FinishedWork,
) (workqueue.Change, error) {
	var zero workqueue.Change
	if ctx == nil || repository == nil || len(finished.Items) != 1 || finished.ReadRevision <= 0 ||
		finished.Task.Task.FinishedAt != nil || finished.Task.Task.CollectionStartedAt != nil ||
		finished.Task.Revision <= 0 || !finished.Task.Task.PublicationComplete {
		return zero, conflict("Managed PostgreSQL rollback no-effect completion requires one unfinished aggregate")
	}
	item := finished.Items[0]
	view, err := repository.work.ReadWork(ctx, finished.Task.Task.ID, item.Item.ID, finished.ReadRevision)
	if err != nil {
		return zero, err
	}
	if view.Task.Revision != finished.Task.Revision || view.Item.Revision != item.Revision ||
		view.Item.Item.Phase != workexecution.Settled || view.Item.Item.Cleanup != workexecution.CleanupNone ||
		view.Item.Item.Result == nil || view.Item.Item.ActiveAttemptID != "" || !validRollbackZeroEffectOutcome(view.Item.Item.Outcome) {
		return zero, conflict("Managed PostgreSQL rollback no-effect completion differs from its settled native work")
	}
	loaded, effects, err := repository.prepareManagedPostgresRollbackZeroEffectFinish(ctx, view)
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

func (repository *Repository) prepareManagedPostgresRollbackZeroEffectFinish(ctx context.Context, view workqueue.View,
) (managedPostgresRollbackZeroEffect, workqueue.Change, error) {
	var zero managedPostgresRollbackZeroEffect
	item := view.Item.Item
	if item.AttemptNumber == 0 {
		revoked, err := repository.work.UnassignedRevocationConditions(ctx, view)
		if err != nil {
			return zero, workqueue.Change{}, err
		}
		loaded, err := repository.readManagedPostgresRollbackZeroEffect(ctx, view, "")
		if err != nil {
			return zero, workqueue.Change{}, err
		}
		ownership, err := repository.readPostgresRollbackOwnerGuards(ctx, workqueue.ResumeView{Work: view},
			loaded.state.storedPostgresRollback, loaded.revision)
		if err != nil {
			return zero, workqueue.Change{}, err
		}
		guards := slices.Concat(loaded.guards, ownership, revoked,
			[]keyvalue.Condition{{Key: managedPostgresRollbackInterruptedPrefix(item.ID), Prefix: true}})
		released, err := repository.releasePostgresRollbackZeroEffectLocks(ctx, view,
			postgresRollbackZeroEffect{state: loaded.state.storedPostgresRollback, revision: loaded.revision}, guards)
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
	loaded, err := repository.readManagedPostgresRollbackZeroEffect(ctx, view, ref.AttemptID)
	if err != nil {
		return zero, workqueue.Change{}, err
	}
	proofKey := managedPostgresRollbackInterruptedKey(ref)
	rows, err := repository.readExact(ctx, view.ReadRevision, proofKey)
	if err != nil {
		return zero, workqueue.Change{}, err
	}
	defer keyvalue.ClearValues(rows)
	if _, err := verifyManagedPostgresRollbackInterrupted(ref, resume, loaded, rows[0]); err != nil {
		return zero, workqueue.Change{}, err
	}
	return loaded, workqueue.Change{Conditions: append(loaded.guards,
		keyvalue.Condition{Key: proofKey, ModRevision: rows[0].ModRevision},
		keyvalue.Condition{Key: workqueue.AttemptKey(ref.AttemptID), ModRevision: indexed.Revision})}, nil
}
