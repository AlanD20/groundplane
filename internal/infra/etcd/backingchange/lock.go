package backingchange

import (
	"context"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/backupruntime"
	"github.com/AlanD20/groundplane/internal/infra/etcd/environmentfence"
	"github.com/AlanD20/groundplane/internal/infra/etcd/hierarchy"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"github.com/AlanD20/groundplane/pkg/errs"
)

func validateLocks(taskID, backingEnvironmentID string, locks []backupruntime.BackupOperationLockRecord) error {
	if len(locks) == 0 || len(locks) > keyvalue.MaximumOperations {
		return errs.New(errs.KindValidationFailed, "Backing Service change requires its bounded lifecycle lock set")
	}
	first := locks[0]
	if ids.Validate(ids.KindOperation, first.OperationID) != nil ||
		!backupruntime.ValidBackupRuntimeInstant(first.CreatedAt) {
		return errs.New(errs.KindValidationFailed, "Backing Service change lock identity is invalid")
	}
	var previousEnvironmentID string
	var includesBacking bool
	for _, lock := range locks {
		if ids.Validate(ids.KindEnvironment, lock.EnvironmentID) != nil ||
			lock.EnvironmentID <= previousEnvironmentID ||
			lock.TaskID != taskID ||
			lock.OperationID != first.OperationID ||
			lock.Kind != backupruntime.BackupOperationBackingChange ||
			lock.CreatedAt != first.CreatedAt ||
			lock.UpdatedAt != first.CreatedAt {
			return errs.New(
				errs.KindValidationFailed,
				"Backing Service change locks must be ordered and share one immutable Task authority",
			)
		}
		previousEnvironmentID = lock.EnvironmentID
		includesBacking = includesBacking || lock.EnvironmentID == backingEnvironmentID
	}
	if !includesBacking {
		return errs.New(errs.KindValidationFailed, "Backing Service change locks must include the Backing Environment")
	}
	return nil
}

// readLocks anchors permission to the same set of locks committed with the
// original ledger. The first grant records that revision for later progress,
// so deleting and recreating even identical locks cannot recover authority.
func (repository *Repository) readLocks(ctx context.Context, loaded snapshot) ([]keyvalue.Condition, int64, error) {
	state := loaded.state
	expectedRevision := state.LockRevision
	if expectedRevision == 0 {
		expectedRevision = loaded.stateRevision
	}
	keys := make([]string, len(state.Locks))
	for index, lock := range state.Locks {
		keys[index] = hierarchy.EnvironmentOperationLockKey(lock.EnvironmentID)
	}
	values, err := repository.readExact(ctx, loaded.view.Work.ReadRevision, keys...)
	if err != nil {
		return nil, 0, err
	}
	defer keyvalue.ClearValues(values)
	guards := make([]keyvalue.Condition, len(keys))
	for index, value := range values {
		if value == nil || value.Key != keys[index] || value.ModRevision != expectedRevision {
			return nil, 0, conflict("Backing Service change no longer owns its original lifecycle lock revision")
		}
		decoded, err := backupruntime.DecodeBackupOperationLockRecord(value.Value)
		if err != nil || decoded != state.Locks[index] {
			return nil, 0, conflict("Backing Service change lifecycle lock differs from the published authority")
		}
		guards[index] = keyvalue.Condition{Key: keys[index], ModRevision: expectedRevision}
	}
	return guards, expectedRevision, nil
}

func (repository *Repository) readReservations(
	ctx context.Context,
	loaded snapshot,
	publicationRevision int64,
) ([]keyvalue.Condition, error) {
	guards, err := repository.work.RequireBackingTaskReservations(
		ctx,
		loaded.view.Work.Task.Task,
		loaded.view.Work.ReadRevision,
	)
	if err != nil {
		return nil, err
	}
	// The native reservation returns its scope ledger followed by each owned
	// Environment reservation. Both sets must cover the same Environments.
	if len(guards) != len(loaded.state.Locks)+1 {
		return nil, conflict("Backing Service Task reservations differ from its lifecycle lock scope")
	}
	selected := make(map[string]bool, len(guards))
	for _, condition := range guards {
		if condition.ModRevision != publicationRevision {
			return nil, conflict("Backing Service change no longer owns its original Task reservation revision")
		}
		selected[condition.Key] = true
	}
	for _, lock := range loaded.state.Locks {
		if !selected[workqueue.TaskReservationKey(workexecution.Claim{ScopeID: lock.EnvironmentID})] {
			return nil, conflict("Backing Service Task reservations omit a lifecycle-locked Environment")
		}
	}
	return guards, nil
}

// prepareSuccessfulRelease is only joined to explicit serving settlement.
// The caller binds the exact authenticated result authority to loaded.
func (repository *Repository) prepareSuccessfulRelease(
	ctx context.Context,
	ref AttemptRef,
	loaded snapshot,
) (workqueue.Change, error) {
	cutover, view := loaded.state.Cutover, loaded.view
	receipts := cutover.Receipts
	if cutover.Pending != nil || len(receipts) == 0 || receipts[len(receipts)-1].Effect.Step != change.VerifyServing ||
		!view.ActiveAttempt || view.ExecutorRevision <= 0 ||
		view.Work.Item.Item.Phase != workexecution.Running || view.Work.Task.Task.Stop != nil {
		return workqueue.Change{}, conflict(
			"Backing Service locks require verified serving and native successful completion",
		)
	}
	guards := append(
		loaded.guards(ref),
		keyvalue.Condition{Key: workqueue.ExecutorKey(ref.Executor), ModRevision: view.ExecutorRevision},
	)
	return repository.prepareOwnedLockReleaseWithin(
		ctx,
		loaded,
		guards,
		keyvalue.MaximumDirectPostgresRestoreOperationsPerArm,
	)
}

func (repository *Repository) prepareLockRelease(ctx context.Context, loaded snapshot, guards []keyvalue.Condition,
	ref AttemptRef,
) (workqueue.Change, error) {
	guards = append(
		guards,
		keyvalue.Condition{Key: workqueue.ExecutorKey(ref.Executor), ModRevision: loaded.view.ExecutorRevision},
	)
	return repository.prepareOwnedLockRelease(ctx, loaded, guards)
}

func (repository *Repository) prepareOwnedLockRelease(
	ctx context.Context,
	loaded snapshot,
	guards []keyvalue.Condition,
) (workqueue.Change, error) {
	return repository.prepareOwnedLockReleaseWithin(ctx, loaded, guards, keyvalue.MaximumOperations)
}

func (repository *Repository) prepareOwnedLockReleaseWithin(
	ctx context.Context,
	loaded snapshot,
	guards []keyvalue.Condition,
	limit int,
) (workqueue.Change, error) {
	locks, lockRevision, err := repository.readLocks(ctx, loaded)
	if err != nil {
		return workqueue.Change{}, err
	}
	reservations, err := repository.readReservations(ctx, loaded, lockRevision)
	if err != nil {
		return workqueue.Change{}, err
	}
	prepared := workqueue.Change{Conditions: guards}
	prepared.Conditions = append(prepared.Conditions, locks...)
	prepared.Conditions = append(prepared.Conditions, reservations...)
	keep := false
	defer func() {
		if !keep {
			keyvalue.ClearMutationValues(prepared.Mutations)
		}
	}()
	for i, lock := range loaded.state.Locks {
		fence, err := environmentfence.LoadOwned(
			ctx,
			repository.store,
			lock.EnvironmentID,
			loaded.view.Work.ReadRevision,
			environmentfence.Owner{Kind: lock.Kind, OperationID: lock.OperationID, TaskID: lock.TaskID},
		)
		if err != nil {
			return workqueue.Change{}, err
		}
		prepared.Conditions, err = keyvalue.MergeExactGuards(prepared.Conditions, fence.TransactionConditions())
		if err != nil {
			return workqueue.Change{}, err
		}
		epoch, err := fence.EpochRewriteMutation()
		if err != nil {
			return workqueue.Change{}, err
		}
		prepared.Mutations = append(prepared.Mutations, epoch,
			keyvalue.Mutation{Type: keyvalue.MutationDelete, Key: locks[i].Key})
	}
	if len(prepared.Conditions)+len(prepared.Mutations) > limit {
		return workqueue.Change{}, errs.New(
			errs.KindValidationFailed,
			"Backing Service lock release exceeds native transaction bounds",
		)
	}
	keep = true
	return prepared, nil
}
