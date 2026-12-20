package backingchange

import (
	"context"
	"strings"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/backupruntime"
	"github.com/AlanD20/groundplane/internal/infra/etcd/hierarchy"
	"github.com/AlanD20/groundplane/internal/infra/etcd/hierarchydeletion"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

// PrepareRetention collects only operation history. The current database
// runtime and applied projection own their portable serving receipts and the
// Blueprint owns immutable desired revisions, independently of Task history.
// Generic BeginCollection must have won its CAS against paired rollback pins.
func (repository *Repository) PrepareRetention(ctx context.Context, view workqueue.View,
	at time.Time, final bool,
) (bool, workqueue.Change, error) {
	var zero workqueue.Change
	task, item := view.Task.Task, view.Item.Item
	if task.Validate() != nil || item.Validate() != nil || task.ExpectedItems != 1 ||
		(task.Action != workexecution.ActionRestore && task.Action != workexecution.ActionRollback) ||
		task.Scope.TenantID != "" || task.TargetID != task.Scope.ProjectID ||
		task.CollectionStartedAt == nil || task.FinishedAt == nil || task.RetainUntil == nil ||
		at.Before(*task.CollectionStartedAt) || at.Before(*task.RetainUntil) ||
		item.Operation != workexecution.BackingChange || item.TaskID != task.ID || item.Input == nil || *item.Input != task.Intent ||
		item.Phase != workexecution.Settled || item.ActiveAttemptID != "" || item.Cleanup != workexecution.CleanupNone ||
		item.Result == nil || item.Outcome != task.Outcome || view.Task.Revision <= 0 || view.Item.Revision <= 0 ||
		view.Task.Revision > view.ReadRevision || view.Item.Revision > view.ReadRevision {
		return false, zero, conflict("Backing Service history requires expired and fully settled execution")
	}
	var owned workqueue.Change
	var locks []backupruntime.BackupOperationLockRecord
	var err error
	if task.Action == workexecution.ActionRestore {
		owned, locks, err = repository.prepareInstanceRestoreRetention(ctx, view, final)
	} else {
		owned, locks, err = repository.preparePostgresRollbackRetention(ctx, view, final)
	}
	if err != nil || len(owned.Conditions) == 0 {
		return false, zero, err
	}
	ready, guards, err := repository.retentionResourceGuards(ctx, view, locks)
	if err != nil || !ready {
		return false, zero, err
	}
	owned.Conditions = append(owned.Conditions, guards...)
	owned.Conditions = append(owned.Conditions,
		keyvalue.Condition{Key: workqueue.TaskKey(task.ID), ModRevision: view.Task.Revision},
		keyvalue.Condition{Key: workqueue.ItemKey(item.ID), ModRevision: view.Item.Revision})
	if !final {
		// Keep the plan and all results through every attempt batch.
		owned.Mutations = nil
		return true, owned, nil
	}
	owned.Conditions = append(
		owned.Conditions,
		keyvalue.Condition{Key: workqueue.AttemptIndexPrefix(item.ID), Prefix: true},
	)
	prefix := strings.TrimSuffix(StateKey(item.ID), "state")
	owned.Mutations = append(
		owned.Mutations,
		keyvalue.Mutation{Type: keyvalue.MutationDelete, Key: prefix, Prefix: true},
	)
	return true, owned, nil
}

func (repository *Repository) prepareInstanceRestoreRetention(ctx context.Context, view workqueue.View, final bool,
) (workqueue.Change, []backupruntime.BackupOperationLockRecord, error) {
	var zero workqueue.Change
	task, item, revision := view.Task.Task, view.Item.Item, view.ReadRevision
	stateKey, publicationKey, grantKey := StateKey(
		item.ID,
	), PostgresServingPublicationKey(
		item.ID,
	), GrantKey(
		item.ID,
		1,
	)
	mysqlPublication := mysqlServingPublicationKey(item.ID)
	values, err := repository.readExact(ctx, revision, stateKey, publicationKey, grantKey, mysqlPublication)
	if err != nil {
		return zero, nil, err
	}
	defer keyvalue.ClearValues(values)
	state, err := decode[storedState](stateKind, values[0], stateKey, revision)
	if err != nil || state.TaskID != task.ID || state.WorkID != item.ID ||
		!state.Plan.Operation.ReplacesFromRecoveryPoint() || state.Cutover.Validate(state.Plan) != nil ||
		validateWork(state.Plan, state.Cutover.Plan, task, item) != nil ||
		validateLocks(task.ID, state.Plan.Environment, state.Locks) != nil {
		return zero, nil, conflict("Backing Service restore history differs from its owned plan")
	}
	owned := workqueue.Change{Conditions: []keyvalue.Condition{{Key: stateKey, ModRevision: values[0].ModRevision}}}
	logicalSuccess := state.Plan.Operation == change.ReplaceWithDatabase && item.Outcome == workexecution.Succeeded
	if state.Plan.Mode == change.Managed && !logicalSuccess {
		logicalBeforeFence := state.Plan.Operation == change.ReplaceWithDatabase && len(state.Cutover.Receipts) == 0 &&
			state.Cutover.Pending != nil && state.Cutover.Pending.Step == change.VerifyCandidate
		if (isManagedPostgresPrePlacementCleanupState(state) || logicalBeforeFence) && state.Attempt != nil &&
			item.Outcome != workexecution.Succeeded {
			_, guards, err := repository.readPostgresCandidateCleanupResult(
				ctx,
				view,
				state,
				values[0].ModRevision,
				*state.Attempt,
			)
			if err != nil {
				return zero, nil, err
			}
			owned.Conditions = append(owned.Conditions, guards...)
			return owned, state.Locks, nil
		}
		if isManagedOriginalRecoveryState(state) && state.Attempt != nil && item.Outcome != workexecution.Succeeded {
			_, guards, err := repository.readManagedOriginalPublication(
				ctx,
				view,
				state,
				values[0].ModRevision,
				*state.Attempt,
			)
			if err != nil {
				return zero, nil, err
			}
			owned.Conditions = append(owned.Conditions, guards...)
			return owned, state.Locks, nil
		}
		if dormantCleanupCheckpointSequence(state) == 0 || state.Attempt == nil ||
			item.Outcome == workexecution.Succeeded {
			return zero, nil, nil
		}
		_, guards, err := repository.readInterruptedDormantCleanupResult(
			ctx,
			view,
			state,
			values[0].ModRevision,
			*state.Attempt,
		)
		if err != nil {
			return zero, nil, err
		}
		owned.Conditions = append(owned.Conditions, guards...)
		return owned, state.Locks, nil
	}
	if state.Plan.Mode != change.Direct && !(logicalSuccess && state.Plan.Mode == change.Managed) {
		return zero, nil, nil
	}
	if state.Cutover.Pending != nil {
		if state.Attempt != nil && state.Cutover.Pending.Step == change.EnableCandidate {
			_, guards, err := repository.readOriginalRecoveryRestoralResult(
				ctx,
				view,
				state,
				values[0].ModRevision,
				*state.Attempt,
			)
			if err != nil {
				return zero, nil, err
			}
			owned.Conditions = append(owned.Conditions, guards...)
			return owned, state.Locks, nil
		}
		if state.Attempt == nil || state.Cutover.Pending.Step != change.VerifyCandidate {
			return zero, nil, nil
		}
		_, guards, err := repository.readPostgresCandidateCleanupResult(
			ctx,
			view,
			state,
			values[0].ModRevision,
			*state.Attempt,
		)
		if err != nil {
			return zero, nil, err
		}
		owned.Conditions = append(owned.Conditions, guards...)
		return owned, state.Locks, nil
	}
	if item.Outcome != workexecution.Succeeded {
		if len(state.Cutover.Receipts) == 1 && state.Attempt != nil &&
			state.Cutover.Receipts[0].Effect.Step == change.VerifyCandidate {
			_, guards, err := repository.readInterruptedDormantCleanupResult(
				ctx,
				view,
				state,
				values[0].ModRevision,
				*state.Attempt,
			)
			if err != nil {
				return zero, nil, err
			}
			owned.Conditions = append(owned.Conditions, guards...)
			return owned, state.Locks, nil
		}
		if !validRollbackZeroEffectOutcome(item.Outcome) || len(state.Cutover.Receipts) != 0 || values[1] != nil ||
			values[2] != nil ||
			values[3] != nil {
			return zero, nil, nil
		}
		owned.Conditions = append(
			owned.Conditions,
			keyvalue.Condition{Key: publicationKey},
			keyvalue.Condition{Key: grantKey},
			keyvalue.Condition{Key: mysqlPublication},
		)
		return owned, state.Locks, nil
	}
	if values[3] != nil {
		if values[1] != nil || logicalSuccess {
			return zero, nil, conflict("Backing Service restore history has conflicting engine publications")
		}
		owned.Conditions = append(owned.Conditions, keyvalue.Condition{Key: publicationKey})
		if err := repository.prepareMySQLRestoreRetention(ctx, view, state, values[0].ModRevision, values[2], values[3], final, &owned); err != nil {
			return zero, nil, err
		}
		return owned, state.Locks, nil
	}
	if !restoreRetentionProof(state, view, values[1]) {
		return zero, nil, conflict("Backing Service restore history lacks exact published serving evidence")
	}
	owned.Conditions = append(
		owned.Conditions,
		keyvalue.Condition{Key: publicationKey, ModRevision: values[1].ModRevision},
	)
	publication, err := decode[PostgresServingPublication](
		postgresServingPublicationKind,
		values[1],
		publicationKey,
		revision,
	)
	if err != nil {
		return zero, nil, err
	}
	guards, err := repository.requirePostgresReplacementHistory(
		ctx,
		*state.Attempt,
		revision,
		state,
		publication,
		values[1],
	)
	if err != nil {
		return zero, nil, err
	}
	owned.Conditions = append(owned.Conditions, guards...)
	if err := repository.prepareInstanceSourceIndexRetirement(ctx, view, state, values[0].ModRevision, values[2], &owned); err != nil {
		return zero, nil, err
	}
	retained, err := repository.preparePostgresRetainedPhysicalExpiry(
		ctx,
		view,
		*state.Attempt,
		state.Plan.PriorVolume,
		final,
	)
	if err != nil {
		return zero, nil, err
	}
	owned.Conditions = append(owned.Conditions, retained.Conditions...)
	owned.Mutations = append(owned.Mutations, retained.Mutations...)
	return owned, state.Locks, nil
}

func restoreRetentionProof(state storedState, view workqueue.View, publicationRow *keyvalue.KeyValue) bool {
	item, revision := view.Item.Item, view.ReadRevision
	receipts := state.Cutover.Receipts
	if len(receipts) == 0 || receipts[len(receipts)-1].Effect.Step != change.VerifyServing ||
		receipts[len(receipts)-1].Proof != *item.Result || state.Attempt == nil || state.Attempt.validate() != nil ||
		state.Attempt.TaskID != item.TaskID || state.Attempt.WorkID != item.ID || state.Attempt.Executor.HostID != item.Placement.HostID ||
		state.Plan.RestoreArtifact == nil {
		return false
	}
	publication, err := decode[PostgresServingPublication](postgresServingPublicationKind, publicationRow,
		PostgresServingPublicationKey(item.ID), revision)
	return err == nil && publicationRow.Version == 1 && publicationRow.ModRevision == view.Item.Revision &&
		publication.Attempt == *state.Attempt && publication.ServiceID == item.TargetID && publication.ServingProof == *item.Result
}

func (repository *Repository) prepareInstanceSourceIndexRetirement(ctx context.Context, view workqueue.View,
	state storedState, stateRevision int64, grantRow *keyvalue.KeyValue, owned *workqueue.Change,
) error {
	revision, ref := view.ReadRevision, *state.Attempt
	grantKey := GrantKey(ref.WorkID, 1)
	grant, err := decode[storedGrant](grantKind, grantRow, grantKey, revision)
	receipt := state.Cutover.Receipts[0]
	if err != nil || grantRow.Version != 1 || grant.Attempt != ref || grant.Effect != receipt.Effect ||
		receipt.Effect.Step != change.VerifyCandidate {
		return conflict("Backing Service restore source lacks an exact completed candidate grant")
	}
	// VerifyCandidate is the PostgreSQL checkpoint that requires the Agent
	// to release the source archive. No interrupted grant can retire an index.
	dormant, err := repository.readRecordedPostgresDormant(ctx, ref, revision, grantRow.ModRevision, stateRevision)
	if err != nil {
		return err
	}
	generation, err := dormant.Observation.Generation()
	if err != nil || generation != receipt.Observed || generation.Runtime != receipt.Proof {
		return conflict("Backing Service restore source lacks its verified dormant candidate")
	}
	_, digest, err := executionplan.BackingInstanceRestoreStagingIdentity(
		ref.TaskID,
		ref.AttemptID,
		state.Plan.RecoveryPoint,
	)
	if err != nil {
		return err
	}
	key := instanceRestoreSourceIndexKey(digest)
	receiptKey := ReceiptKey(ref.WorkID, 1)
	rows, err := repository.readExact(ctx, revision, key, receiptKey)
	if err != nil {
		return err
	}
	defer keyvalue.ClearValues(rows)
	index, err := decodeInstanceRestoreSourceIndex(rows[0], key, revision, digest)
	if err != nil || rows[0].ModRevision != grantRow.ModRevision || index.Attempt != ref ||
		index.Plan != state.Cutover.Plan || index.Artifact != *state.Plan.RestoreArtifact {
		return conflict("Backing Service restore source index differs from its original candidate grant")
	}
	native, err := decode[storedReceipt](receiptKind, rows[1], receiptKey, revision)
	if err != nil || rows[1].Version != 1 || rows[1].ModRevision <= dormant.ReplayRevision ||
		rows[1].ModRevision >= stateRevision ||
		native.Attempt != ref ||
		native.Report.Receipt != receipt ||
		native.Report.GrantRevision != grantRow.ModRevision {
		return conflict("Backing Service restore source lacks the committed candidate receipt")
	}
	owned.Conditions = append(owned.Conditions, dormant.Change.Conditions...)
	owned.Conditions = append(
		owned.Conditions,
		keyvalue.Condition{Key: grantKey, ModRevision: grantRow.ModRevision},
		keyvalue.Condition{
			Key:         key,
			ModRevision: rows[0].ModRevision,
		},
		keyvalue.Condition{Key: receiptKey, ModRevision: rows[1].ModRevision},
	)
	owned.Mutations = append(owned.Mutations, keyvalue.Mutation{Type: keyvalue.MutationDelete, Key: key})
	return nil
}

func (repository *Repository) preparePostgresRollbackRetention(ctx context.Context, view workqueue.View, final bool,
) (workqueue.Change, []backupruntime.BackupOperationLockRecord, error) {
	var zero workqueue.Change
	task, item, revision := view.Task.Task, view.Item.Item, view.ReadRevision
	stateKey, publicationKey, fenceKey := postgresRollbackStateKey(
		item.ID,
	), postgresRollbackPublicationKey(
		item.ID,
	), postgresRollbackFenceGrantKey(
		item.ID,
	)
	rows, err := repository.readExact(ctx, revision, stateKey, publicationKey, fenceKey)
	if err != nil {
		return zero, nil, err
	}
	defer keyvalue.ClearValues(rows)
	state, err := decode[storedPostgresRollback](postgresRollbackStateKind, rows[0], stateKey, revision)
	if err != nil || state.TaskID != task.ID || state.WorkID != item.ID || state.Forward.validate() != nil ||
		state.Forward.TaskID == task.ID || state.Forward.Executor.HostID != item.Placement.HostID ||
		state.Progress.Plan != task.Intent || state.Progress.Validate(state.Plan) != nil ||
		validateLocks(task.ID, task.Scope.EnvironmentID, state.Locks) != nil {
		return zero, nil, conflict("Backing Service rollback history differs from its owned plan")
	}
	if state.Plan.Mode != change.Direct || state.Progress.Pending != nil {
		return zero, nil, nil
	}
	owned := workqueue.Change{Conditions: []keyvalue.Condition{{Key: stateKey, ModRevision: rows[0].ModRevision}}}
	if item.Outcome != workexecution.Succeeded {
		if !validRollbackZeroEffectOutcome(item.Outcome) || len(state.Progress.Receipts) != 0 || rows[1] != nil ||
			rows[2] != nil {
			return zero, nil, nil
		}
		owned.Conditions = append(
			owned.Conditions,
			keyvalue.Condition{Key: publicationKey},
			keyvalue.Condition{Key: fenceKey},
		)
		return owned, state.Locks, nil
	}
	publication, err := decode[postgresRollbackPublication](
		postgresRollbackPublicationKind,
		rows[1],
		publicationKey,
		revision,
	)
	if err != nil || rows[1].Version != 1 || rows[1].ModRevision != view.Item.Revision ||
		len(state.Progress.Receipts) == 0 ||
		state.Progress.Receipts[len(state.Progress.Receipts)-1].Effect.Step != change.VerifyOriginalServing ||
		state.Progress.Receipts[len(state.Progress.Receipts)-1].Proof != *item.Result ||
		publication.Proof != *item.Result ||
		publication.Attempt.validate() != nil ||
		publication.Attempt.WorkID != item.ID ||
		publication.Attempt.TaskID != task.ID ||
		publication.ServiceID != item.TargetID ||
		publication.OriginalVolumeID != state.Plan.Request.Retained.VolumeID {
		return zero, nil, conflict("Backing Service rollback history lacks exact published serving evidence")
	}
	owned.Conditions = append(
		owned.Conditions,
		keyvalue.Condition{Key: publicationKey, ModRevision: rows[1].ModRevision},
	)
	retained, err := repository.preparePostgresRetainedPhysicalExpiry(
		ctx,
		view,
		publication.Attempt,
		state.Plan.Candidate.VolumeID,
		final,
	)
	if err != nil {
		return zero, nil, err
	}
	owned.Conditions = append(owned.Conditions, retained.Conditions...)
	owned.Mutations = append(owned.Mutations, retained.Mutations...)
	return owned, state.Locks, nil
}

func (repository *Repository) retentionResourceGuards(ctx context.Context, view workqueue.View,
	locks []backupruntime.BackupOperationLockRecord,
) (bool, []keyvalue.Condition, error) {
	task := view.Task.Task
	keys := []string{hierarchydeletion.HierarchyDeletionTombstoneKey("backing-service", task.Scope.ProjectID),
		hierarchydeletion.HierarchyDeletionTombstoneKey("project", task.Scope.ProjectID),
		hierarchydeletion.HierarchyDeletionTombstoneKey("environment", task.Scope.EnvironmentID)}
	tombstones := len(keys)
	for _, lock := range locks {
		keys = append(keys, hierarchy.EnvironmentOperationLockKey(lock.EnvironmentID))
	}
	rows, err := repository.readExact(ctx, view.ReadRevision, keys...)
	if err != nil {
		return false, nil, err
	}
	defer keyvalue.ClearValues(rows)
	guards := make([]keyvalue.Condition, 0, len(keys))
	for i, row := range rows {
		guard := keyvalue.Condition{Key: keys[i]}
		if row != nil {
			if i < tombstones {
				return false, nil, nil
			}
			lock, err := backupruntime.DecodeBackupOperationLockRecord(row.Value)
			if err != nil {
				return false, nil, err
			}
			if lock.TaskID == task.ID {
				return false, nil, nil
			}
			guard.ModRevision = row.ModRevision
		}
		guards = append(guards, guard)
	}
	return true, guards, nil
}
