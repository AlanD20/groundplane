package backingchange

import (
	"context"
	"strings"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/backupruntime"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

type postgresRollbackCheckpointScope struct {
	state       keyvalue.Condition
	history     keyvalue.Condition
	workID      string
	forwardWork string
	managed     bool
}

func logicalPostgresRollbackCheckpointScope(conditions []keyvalue.Condition) (postgresRollbackCheckpointScope, bool) {
	var scope postgresRollbackCheckpointScope
	statePrefix := strings.TrimSuffix(StateKey(""), "/state")
	for _, guard := range conditions {
		if guard.ModRevision <= 0 || guard.Prefix {
			continue
		}
		path, ok := strings.CutPrefix(guard.Key, statePrefix)
		if !ok {
			continue
		}
		workID, suffix, ok := strings.Cut(path, "/state/")
		if !ok || ids.Validate(ids.KindWorkItem, workID) != nil {
			continue
		}
		switch suffix {
		case "postgres-rollback", "managed-postgres-rollback":
			if scope.state.Key != "" {
				return postgresRollbackCheckpointScope{}, false
			}
			scope.state, scope.workID = guard, workID
			scope.managed = suffix == "managed-postgres-rollback"
		case "postgres-replacement-access":
			if scope.history.Key != "" {
				return postgresRollbackCheckpointScope{}, false
			}
			scope.history, scope.forwardWork = guard, workID
		}
	}
	return scope, scope.state.Key != "" && scope.history.Key != "" && scope.workID != scope.forwardWork
}

func validatePostgresRollbackCheckpointBounds(conditions []keyvalue.Condition, mutations []keyvalue.Mutation) error {
	_, logical := logicalPostgresRollbackCheckpointScope(conditions)
	_, managed := managedPostgresRollbackCheckpointScope(conditions)
	if !logical && !managed {
		return backupruntime.ValidateBackupRuntimeTransactionBounds(conditions, mutations)
	}
	if max(len(conditions), len(mutations)) > keyvalue.MaximumDirectPostgresRestoreOperationsPerArm {
		return conflict("PostgreSQL rollback checkpoint exceeds its atomic limit")
	}
	return nil
}

// CommitPostgresRollbackCheckpoint is a closed lane for the reviewed Managed
// path and rollback of a logical replacement. It admits only scoped writes.
func (repository *Repository) CommitPostgresRollbackCheckpoint(ctx context.Context, checkpoint workqueue.Change,
	grantRevision, replayRevision int64,
) (_ int64, handled bool, _ error) {
	scope, logical := logicalPostgresRollbackCheckpointScope(checkpoint.Conditions)
	if !logical {
		var managed bool
		scope, managed = managedPostgresRollbackCheckpointScope(checkpoint.Conditions)
		if !managed {
			return 0, false, nil
		}
	}
	verify := repository.verifyManagedPostgresRollbackCheckpointScope
	if logical {
		verify = repository.verifyLogicalPostgresRollbackCheckpointScope
	}
	if err := verify(ctx, scope, checkpoint); err != nil {
		return 0, true, err
	}
	if len(checkpoint.Mutations) == 0 {
		return replayRevision, true, repository.confirmGrantReplay(
			ctx,
			checkpoint.Conditions,
			keyvalue.MaximumDirectPostgresRestoreOperationsPerArm,
		)
	}
	committed, err := repository.commitPostgresServingPublication(ctx, checkpoint, nil)
	keyvalue.ClearValues(committed.FailureReads)
	if err != nil {
		return 0, true, err
	}
	if !committed.Succeeded || committed.Revision <= grantRevision {
		return 0, true, conflict("PostgreSQL rollback checkpoint lost its exact authority")
	}
	return committed.Revision, true, nil
}

func managedPostgresRollbackCheckpointScope(conditions []keyvalue.Condition) (postgresRollbackCheckpointScope, bool) {
	var scope postgresRollbackCheckpointScope
	statePrefix := strings.TrimSuffix(StateKey(""), "/state")
	for _, guard := range conditions {
		path, matches := strings.CutPrefix(guard.Key, statePrefix)
		workID, matchesState := strings.CutSuffix(path, "/state/managed-postgres-rollback")
		if !matches || !matchesState || ids.Validate(ids.KindWorkItem, workID) != nil || guard.Prefix ||
			guard.ModRevision <= 0 {
			continue
		}
		if scope.state.Key != "" {
			return postgresRollbackCheckpointScope{}, false
		}
		scope = postgresRollbackCheckpointScope{state: guard, workID: workID, managed: true}
	}
	return scope, scope.state.Key != ""
}

func (repository *Repository) verifyManagedPostgresRollbackCheckpointScope(
	ctx context.Context,
	scope postgresRollbackCheckpointScope,
	checkpoint workqueue.Change,
) error {
	read, err := repository.store.GetMany(ctx, keyvalue.GetManyRequest{Keys: []string{scope.state.Key}})
	if err != nil {
		return err
	}
	if read == nil || len(read.Values) != 1 {
		return conflict("Managed PostgreSQL rollback checkpoint authority is unavailable")
	}
	defer keyvalue.ClearValues(read.Values)
	row := read.Values[0]
	state, err := decode[storedManagedPostgresRollback](
		managedPostgresRollbackStateKind,
		row,
		scope.state.Key,
		read.ReadRevision,
	)
	if err != nil || !keyvalue.ConditionMatchesRead(scope.state, row) || state.WorkID != scope.workID ||
		state.Forward.validate() != nil {
		return conflict("Managed PostgreSQL rollback checkpoint differs from its reviewed Work")
	}
	return repository.verifyPostgresRollbackCheckpointWork(ctx, scope, state.TaskID, read.ReadRevision, checkpoint)
}

func (repository *Repository) verifyLogicalPostgresRollbackCheckpointScope(
	ctx context.Context,
	scope postgresRollbackCheckpointScope,
	checkpoint workqueue.Change,
) error {
	publicationKey := PostgresServingPublicationKey(scope.forwardWork)
	if !containsRollbackCheckpointGuard(checkpoint.Conditions, publicationKey, scope.history.ModRevision) {
		return conflict("logical PostgreSQL rollback checkpoint lacks its exact serving lineage")
	}
	keys := []string{scope.state.Key, publicationKey, scope.history.Key}
	read, err := repository.store.GetMany(ctx, keyvalue.GetManyRequest{Keys: keys})
	if err != nil {
		return err
	}
	if read == nil || len(read.Values) != len(keys) {
		return conflict("logical PostgreSQL rollback checkpoint authority is unavailable")
	}
	defer keyvalue.ClearValues(read.Values)
	rows := read.Values
	if !keyvalue.ConditionMatchesRead(scope.state, rows[0]) || !keyvalue.ConditionMatchesRead(scope.history, rows[2]) {
		return conflict("logical PostgreSQL rollback checkpoint authority changed")
	}
	var state storedPostgresRollback
	if scope.managed {
		managed, decodeErr := decode[storedManagedPostgresRollback](
			managedPostgresRollbackStateKind,
			rows[0],
			keys[0],
			read.ReadRevision,
		)
		state, err = managed.storedPostgresRollback, decodeErr
	} else {
		state, err = decode[storedPostgresRollback](postgresRollbackStateKind, rows[0], keys[0], read.ReadRevision)
	}
	if err != nil || state.WorkID != scope.workID || state.Forward.WorkID != scope.forwardWork ||
		state.Forward.validate() != nil {
		return conflict("logical PostgreSQL rollback checkpoint does not belong to its native Work")
	}
	publication, err := decode[PostgresServingPublication](
		postgresServingPublicationKind,
		rows[1],
		keys[1],
		read.ReadRevision,
	)
	if err != nil {
		return err
	}
	history, err := decodePostgresReplacementAccessHistory(publication, rows[1], rows[2], scope.forwardWork)
	if err != nil {
		return err
	}
	defer history.clear()
	if history.TaskID != state.Forward.TaskID || history.Plan != state.Plan.ForwardPlan ||
		!containsRollbackCheckpointGuard(checkpoint.Conditions, workqueue.TaskKey(state.TaskID), 0) ||
		!containsRollbackCheckpointGuard(checkpoint.Conditions, workqueue.ItemKey(state.WorkID), 0) {
		return conflict("logical PostgreSQL rollback checkpoint differs from its reviewed native authority")
	}
	return repository.verifyPostgresRollbackCheckpointWork(ctx, scope, state.TaskID, read.ReadRevision, checkpoint)
}

func (repository *Repository) verifyPostgresRollbackCheckpointWork(
	ctx context.Context,
	scope postgresRollbackCheckpointScope,
	taskID string,
	revision int64,
	checkpoint workqueue.Change,
) error {
	view, err := repository.work.ReadWork(ctx, taskID, scope.workID, revision)
	if err != nil {
		return err
	}
	if view.Task.Task.Action != workexecution.ActionRollback || !view.Task.Task.PublicationComplete ||
		view.Item.Item.Operation != workexecution.BackingChange || view.Item.Item.Phase != workexecution.Running ||
		!containsRollbackCheckpointGuard(checkpoint.Conditions, workqueue.TaskKey(taskID), view.Task.Revision) ||
		!containsRollbackCheckpointGuard(checkpoint.Conditions, workqueue.ItemKey(scope.workID), view.Item.Revision) {
		return conflict("PostgreSQL rollback checkpoint requires the exact running native Work")
	}
	return validatePostgresRollbackCheckpointWrites(scope, checkpoint, view.Item.Item.ActiveAttemptID)
}

func containsRollbackCheckpointGuard(conditions []keyvalue.Condition, key string, revision int64) bool {
	for _, condition := range conditions {
		if condition.Key == key && !condition.Prefix && condition.ModRevision >= 0 &&
			(revision == 0 && condition.ModRevision > 0 || revision == condition.ModRevision && revision > 0) {
			return true
		}
	}
	return false
}

func validatePostgresRollbackCheckpointWrites(scope postgresRollbackCheckpointScope, checkpoint workqueue.Change,
	attemptID string,
) error {
	prefix := scope.state.Key + "/"
	for _, mutation := range checkpoint.Mutations {
		if mutation.Type != keyvalue.MutationPut || mutation.Prefix {
			return conflict("PostgreSQL rollback checkpoint may only publish scoped observations")
		}
		if mutation.Key == scope.state.Key || strings.HasPrefix(mutation.Key, prefix) {
			continue
		}
		if ids.Validate(ids.KindAttempt, attemptID) != nil || mutation.Key != workqueue.CheckpointKey(attemptID) ||
			!containsRollbackCheckpointGuard(checkpoint.Conditions, workqueue.AttemptKey(attemptID), 0) {
			return conflict("PostgreSQL rollback checkpoint writes outside its native Work")
		}
	}
	return nil
}
