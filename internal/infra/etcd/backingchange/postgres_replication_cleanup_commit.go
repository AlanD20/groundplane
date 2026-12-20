package backingchange

import (
	"context"

	"github.com/AlanD20/groundplane/internal/infra/etcd/backupruntime"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"github.com/AlanD20/groundplane/pkg/errs"
)

func (repository *Repository) preparePostgresReplicationCleanupLockRelease(ctx context.Context, loaded snapshot,
	guards []keyvalue.Condition, protected bool,
) (workqueue.Change, error) {
	if !protected {
		return repository.prepareOwnedLockRelease(ctx, loaded, guards)
	}
	return repository.prepareOwnedLockReleaseWithin(
		ctx,
		loaded,
		guards,
		keyvalue.MaximumDirectPostgresRestoreOperationsPerArm,
	)
}

func (repository *Repository) validatePostgresReplicationCleanupBounds(
	ctx context.Context,
	transaction workqueue.Change,
	protected bool,
) error {
	if !protected {
		return backupruntime.ValidateBackupRuntimeTransactionBounds(transaction.Conditions, transaction.Mutations)
	}
	compares := len(keyvalue.ImageSelectionConditions(ctx, transaction.Conditions))
	budget, err := repository.work.Measure(ctx, transaction)
	if err != nil {
		return err
	}
	if max(compares, len(transaction.Mutations)) > keyvalue.MaximumDirectPostgresRestoreOperationsPerArm ||
		budget.Bytes > keyvalue.MaximumBytes {
		return errs.Newf(
			errs.KindValidationFailed,
			"PostgreSQL protected preparation settlement exceeds its atomic limit: %d comparisons, %d writes, %d/%d bytes",
			compares,
			len(transaction.Mutations),
			budget.Bytes,
			keyvalue.MaximumBytes,
		)
	}
	return nil
}

// CommitInterruptedPostgresReplicationBridgeSettlement commits the already
// prepared protected-source cleanup decision within the closed PostgreSQL
// transaction bounds. A prior receipt can only be reopened under its guards.
func (repository *Repository) CommitInterruptedPostgresReplicationBridgeSettlement(ctx context.Context,
	prepared PreparedPostgresReplicationBridgeSettlement, session []keyvalue.Condition,
) (int64, error) {
	if prepared.ProtectedSourceTLSRetiredRevision <= 0 || prepared.ProtectedSourceTLSRetiredEvidence.Validate() != nil {
		keyvalue.ClearMutationValues(prepared.Change.Mutations)
		return 0, invalidPostgresReplicationBridgeRetirement()
	}
	return repository.commitPostgresReplicationProtectedCleanup(
		ctx,
		prepared.Change,
		session,
		prepared.Grant.Revision,
		prepared.ReplayRevision,
	)
}

// CommitInterruptedPostgresReplicationWALRestored commits the verified
// protected-source WAL restoration and completion as one exact transaction.
func (repository *Repository) CommitInterruptedPostgresReplicationWALRestored(ctx context.Context,
	prepared PreparedInterruptedPostgresReplicationWALRestored, session []keyvalue.Condition,
) (int64, error) {
	if prepared.Scope.ProtectedSourceTLSRetiredRevision <= 0 ||
		prepared.Scope.ProtectedSourceTLSRetiredEvidence.Validate() != nil {
		keyvalue.ClearMutationValues(prepared.Change.Mutations)
		return 0, invalidPostgresReplicationWALUndo()
	}
	return repository.commitPostgresReplicationProtectedCleanup(
		ctx,
		prepared.Change,
		session,
		prepared.Scope.Undo.Revision,
		prepared.ReplayRevision,
	)
}

func (repository *Repository) commitPostgresReplicationProtectedCleanup(
	ctx context.Context,
	transaction workqueue.Change,
	session []keyvalue.Condition,
	grantRevision, replayRevision int64,
) (int64, error) {
	if len(transaction.Mutations) == 0 {
		conditions, err := keyvalue.MergeExactGuards(transaction.Conditions, session)
		if err != nil {
			return 0, err
		}
		if replayRevision <= grantRevision {
			return 0, conflict("PostgreSQL protected preparation has no committed cleanup proof")
		}
		if err := repository.confirmGrantReplay(ctx, conditions, keyvalue.MaximumDirectPostgresRestoreOperationsPerArm); err != nil {
			return 0, err
		}
		return replayRevision, nil
	}
	result, err := repository.commitPostgresServingPublication(ctx, transaction, session)
	keyvalue.ClearValues(result.FailureReads)
	if err != nil {
		return 0, err
	}
	if !result.Succeeded || result.Revision <= grantRevision {
		return 0, conflict("PostgreSQL protected preparation authority changed before cleanup committed")
	}
	return result.Revision, nil
}
