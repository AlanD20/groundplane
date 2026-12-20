package backingchange

import (
	"context"

	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

// CommitInterruptedPostgresReplicationAfterStandbyCheckpoint handles only
// preparatory cleanup with an exact committed standby access retirement receipt.
// Transactions without that receipt continue through the ordinary checkpoint.
func (repository *Repository) CommitInterruptedPostgresReplicationAfterStandbyCheckpoint(
	ctx context.Context, ref AttemptRef, actor workexecution.Identity, transaction workqueue.Change,
	session []keyvalue.Condition, predecessorRevision, replayRevision int64,
) (revision int64, handled bool, err error) {
	receiptKey := postgresReplicationStandbyAccessRetiredKey(ref.WorkID)
	receiptRevision, guarded := postgresReplicationExactCheckpointGuard(transaction.Conditions, receiptKey)
	if !guarded || receiptRevision == 0 {
		return 0, false, nil
	}
	defer keyvalue.ClearMutationValues(transaction.Mutations)
	executorRevision, executorGuarded := postgresReplicationExactCheckpointGuard(
		transaction.Conditions,
		workqueue.ExecutorKey(actor),
	)
	if ref.validate() != nil || !validBridgeRetirementActor(ref.Executor, actor, actor) || !executorGuarded ||
		executorRevision <= 0 || predecessorRevision < 0 || replayRevision < 0 ||
		!validPostgresReplicationAfterStandbyCheckpoint(ref, actor, transaction, predecessorRevision, replayRevision) {
		return 0, true, invalidPostgresReplicationStandbyAccessRetirement()
	}
	for _, key := range postgresReplicationStandbySuccessorKeys(ref.WorkID) {
		if modRevision, ok := postgresReplicationExactCheckpointGuard(transaction.Conditions, key); !ok ||
			modRevision != 0 {
			return 0, true, invalidPostgresReplicationStandbyAccessRetirement()
		}
	}
	read, err := repository.store.GetMany(ctx, keyvalue.GetManyRequest{Keys: []string{receiptKey}})
	if err != nil {
		return 0, true, err
	}
	if read == nil || len(read.Values) != 1 {
		return 0, true, invalidPostgresReplicationStandbyAccessRetirement()
	}
	defer keyvalue.ClearValues(read.Values)
	row := read.Values[0]
	saved, err := decode[storedPostgresReplicationStandbyAccessRetired](
		postgresReplicationStandbyAccessRetiredKind, row, receiptKey, read.ReadRevision)
	if err != nil || row.ModRevision != receiptRevision || row.Version != 1 || saved.Forward != ref ||
		!validBridgeRetirementActor(ref.Executor, actor, saved.Retired.Actor) {
		return 0, true, invalidPostgresReplicationStandbyAccessRetirement()
	}
	if len(transaction.Mutations) == 0 {
		conditions, err := keyvalue.MergeExactGuards(transaction.Conditions, session)
		if err != nil {
			return 0, true, err
		}
		return replayRevision, true, repository.confirmGrantReplay(
			ctx,
			conditions,
			keyvalue.MaximumDirectPostgresRestoreOperationsPerArm,
		)
	}
	committed, err := repository.commitPostgresServingPublication(ctx, transaction, session)
	keyvalue.ClearValues(committed.FailureReads)
	if err != nil {
		return 0, true, err
	}
	if !committed.Succeeded || committed.Revision <= max(receiptRevision, predecessorRevision) {
		return 0, true, invalidPostgresReplicationStandbyAccessRetirement()
	}
	return committed.Revision, true, nil
}

func postgresReplicationExactCheckpointGuard(guards []keyvalue.Condition, key string) (int64, bool) {
	for _, guard := range guards {
		if guard.Key == key && !guard.Prefix {
			return guard.ModRevision, true
		}
	}
	return 0, false
}

func validPostgresReplicationAfterStandbyCheckpoint(
	ref AttemptRef,
	actor workexecution.Identity,
	transaction workqueue.Change,
	predecessorRevision, replayRevision int64,
) bool {
	switch len(transaction.Mutations) {
	case 0:
		if replayRevision == 0 {
			return true
		}
		if replayRevision <= predecessorRevision {
			return false
		}
		for _, guard := range transaction.Conditions {
			if !guard.Prefix && guard.ModRevision == replayRevision &&
				(postgresReplicationAfterStandbyCheckpointKey(ref.WorkID, actor, guard.Key, predecessorRevision) ||
					isPostgresReplicationAfterStandbyRetryHead(ref.WorkID, guard.Key)) {
				return true
			}
		}
		return false
	case 1:
		mutation := transaction.Mutations[0]
		revision, guarded := postgresReplicationExactCheckpointGuard(transaction.Conditions, mutation.Key)
		return replayRevision == 0 && mutation.Type == keyvalue.MutationPut && len(mutation.Value) > 0 &&
			guarded && revision == 0 && postgresReplicationAfterStandbyCheckpointKey(ref.WorkID, actor, mutation.Key, predecessorRevision)
	case 2:
		return replayRevision == 0 && validPostgresReplicationAfterStandbyRetry(ref, transaction, predecessorRevision)
	default:
		return false
	}
}

func isPostgresReplicationAfterStandbyRetryHead(workID, key string) bool {
	switch key {
	case postgresReplicationProtectedSourceContinuationHeadKey(workID),
		postgresReplicationProtectedSourceReloadRetryHeadKey(workID),
		postgresReplicationProtectedSourceRoleRetirementRetryHeadKey(workID),
		postgresReplicationProtectedSourceTLSRetirementRetryHeadKey(workID):
		return true
	default:
		return false
	}
}

func postgresReplicationAfterStandbyCheckpointKey(
	workID string,
	actor workexecution.Identity,
	key string,
	predecessor int64,
) bool {
	switch key {
	case postgresReplicationProtectedSourceRecoveryObservationKey(workID, actor),
		postgresReplicationProtectedSourceUndoPartialObservationKey(workID, 0, actor),
		postgresReplicationProtectedSourceUndoPartialObservationKey(workID, predecessor, actor),
		postgresReplicationProtectedSourceReloadRecoveryObservationKey(workID, predecessor, actor),
		postgresReplicationProtectedSourceRoleRetirementRecoveryObservationKey(workID, predecessor, actor),
		postgresReplicationProtectedSourceTLSRetirementRecoveryObservationKey(workID, predecessor, actor),
		postgresReplicationProtectedSourceUndoKey(workID),
		postgresReplicationProtectedSourceFilesRestoredKey(workID),
		postgresReplicationProtectedSourceSQLObservationKey(workID, actor),
		postgresReplicationProtectedSourceReloadKey(workID),
		postgresReplicationProtectedSourceReloadedKey(workID),
		postgresReplicationProtectedSourceRoleRetirementKey(workID),
		postgresReplicationProtectedSourceRoleRetiredKey(workID),
		postgresReplicationProtectedSourceTLSRetirementKey(workID),
		postgresReplicationProtectedSourceTLSRetiredKey(workID),
		postgresReplicationSeedRecoveryObservationKey(workID, actor),
		postgresReplicationSeedStopKey(workID),
		postgresReplicationSeedStoppedKey(workID),
		postgresReplicationAdmittedSeedRemovalKey(workID),
		postgresReplicationAdmittedSeedRemovedKey(workID),
		postgresReplicationAdmittedSeedStageKey(workID),
		postgresReplicationAdmittedSeedStageRetiredKey(workID),
		postgresReplicationSeedHelperRetirementKey(workID),
		postgresReplicationSeedHelperRetiredKey(workID),
		postgresReplicationSlotRecoveryObservationKey(workID),
		postgresReplicationSlotRetirementKey(workID),
		postgresReplicationSlotRetiredKey(workID),
		postgresReplicationSeedStageRetirementKey(workID),
		postgresReplicationSeedStageRetiredKey(workID),
		postgresReplicationBridgeAttachObservationKey(workID),
		postgresReplicationBridgeDetachKey(workID),
		postgresReplicationBridgeDetachedKey(workID),
		postgresReplicationBridgeRetirementKey(workID),
		postgresReplicationBridgeRetiredKey(workID),
		postgresReplicationWALRecoveryObservationKey(workID, actor),
		postgresReplicationWALUndoKey(workID):
		return true
	default:
		return false
	}
}

func validPostgresReplicationAfterStandbyRetry(
	ref AttemptRef,
	transaction workqueue.Change,
	predecessorRevision int64,
) bool {
	child, head := transaction.Mutations[0], transaction.Mutations[1]
	if child.Type != keyvalue.MutationPut || head.Type != keyvalue.MutationPut || len(child.Value) == 0 ||
		len(head.Value) == 0 ||
		predecessorRevision <= 0 {
		return false
	}
	workID := ref.WorkID
	var kind string
	var childKey func(string, int64) string
	switch head.Key {
	case postgresReplicationProtectedSourceContinuationHeadKey(workID):
		kind, childKey = postgresReplicationProtectedSourceContinuationHeadKind, postgresReplicationProtectedSourceContinuationKey
	case postgresReplicationProtectedSourceReloadRetryHeadKey(workID):
		kind, childKey = postgresReplicationProtectedSourceReloadRetryHeadKind, postgresReplicationProtectedSourceReloadRetryKey
	case postgresReplicationProtectedSourceRoleRetirementRetryHeadKey(workID):
		kind, childKey = postgresReplicationProtectedSourceRoleRetirementRetryHeadKind, postgresReplicationProtectedSourceRoleRetirementRetryKey
	case postgresReplicationProtectedSourceTLSRetirementRetryHeadKey(workID):
		kind, childKey = postgresReplicationProtectedSourceTLSRetirementRetryHeadKind, postgresReplicationProtectedSourceTLSRetirementRetryKey
	default:
		return false
	}
	record, err := decode[storedPostgresReplicationProtectedSourceContinuationHead](
		kind, &keyvalue.KeyValue{Key: head.Key, Value: head.Value, ModRevision: predecessorRevision},
		head.Key, predecessorRevision)
	childRevision, childGuarded := postgresReplicationExactCheckpointGuard(transaction.Conditions, child.Key)
	headRevision, headGuarded := postgresReplicationExactCheckpointGuard(transaction.Conditions, head.Key)
	return err == nil && (record.Predecessor > 0 || kind == postgresReplicationProtectedSourceContinuationHeadKind) &&
		record.Predecessor >= 0 && record.Predecessor < predecessorRevision &&
		child.Key == childKey(workID, record.Predecessor) && childGuarded && childRevision == 0 &&
		headGuarded && (headRevision == 0 || headRevision == record.Predecessor)
}
