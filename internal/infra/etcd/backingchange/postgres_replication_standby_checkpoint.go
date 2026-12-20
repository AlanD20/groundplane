package backingchange

import (
	"context"

	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

// CommitInterruptedPostgresReplicationStandbyCheckpoint confirms a delivered
// standby recovery scope or commits its prepared single-step custody record.
// The original protected source and candidate remain part of the same atomic
// decision even when their compares exceed the general Work budget.
func (repository *Repository) CommitInterruptedPostgresReplicationStandbyCheckpoint(ctx context.Context,
	ref AttemptRef, actor workexecution.Identity, transaction workqueue.Change, session []keyvalue.Condition,
	predecessorRevision, replayRevision int64,
) (int64, error) {
	defer keyvalue.ClearMutationValues(transaction.Mutations)
	if ref.validate() != nil || !validBridgeRetirementActor(ref.Executor, actor, actor) || predecessorRevision < 0 ||
		replayRevision < 0 {
		return 0, invalidPostgresReplicationInterruptedStandby()
	}
	switch len(transaction.Mutations) {
	case 0:
		if (predecessorRevision != 0 || replayRevision != 0) && replayRevision <= predecessorRevision {
			return 0, invalidPostgresReplicationInterruptedStandby()
		}
		conditions, err := keyvalue.MergeExactGuards(transaction.Conditions, session)
		if err != nil {
			return 0, err
		}
		if err := repository.confirmGrantReplay(ctx, conditions, keyvalue.MaximumDirectPostgresRestoreOperationsPerArm); err != nil {
			return 0, err
		}
		return replayRevision, nil
	case 1:
		if predecessorRevision == 0 || replayRevision != 0 ||
			!validInterruptedStandbyCheckpointMutation(ref, actor, transaction) {
			return 0, invalidPostgresReplicationInterruptedStandby()
		}
	case 2:
		if predecessorRevision == 0 || replayRevision != 0 ||
			!validInterruptedStandbyRetryMutation(ref, transaction, predecessorRevision) {
			return 0, invalidPostgresReplicationInterruptedStandby()
		}
	default:
		return 0, invalidPostgresReplicationInterruptedStandby()
	}
	committed, err := repository.commitPostgresServingPublication(ctx, transaction, session)
	keyvalue.ClearValues(committed.FailureReads)
	if err != nil {
		return 0, err
	}
	if !committed.Succeeded || committed.Revision <= predecessorRevision {
		return 0, invalidPostgresReplicationInterruptedStandby()
	}
	return committed.Revision, nil
}

func validInterruptedStandbyRetryMutation(
	ref AttemptRef,
	transaction workqueue.Change,
	predecessorRevision int64,
) bool {
	child, head := transaction.Mutations[0], transaction.Mutations[1]
	if child.Type != keyvalue.MutationPut || head.Type != keyvalue.MutationPut || len(child.Value) == 0 ||
		len(head.Value) == 0 {
		return false
	}
	stop := head.Key == postgresReplicationStandbyStopRetryHeadKey(ref.WorkID) &&
		child.Key == postgresReplicationStandbyStopRetryKey(ref.WorkID, predecessorRevision)
	removal := head.Key == postgresReplicationStandbyRemovalRetryHeadKey(ref.WorkID) &&
		child.Key == postgresReplicationStandbyRemovalRetryKey(ref.WorkID, predecessorRevision)
	access := head.Key == postgresReplicationStandbyAccessRetirementRetryHeadKey(ref.WorkID) &&
		child.Key == postgresReplicationStandbyAccessRetirementRetryKey(ref.WorkID, predecessorRevision)
	if !stop && !removal && !access {
		return false
	}
	var childAbsent, exactHead bool
	for _, condition := range transaction.Conditions {
		childAbsent = childAbsent || condition.Key == child.Key && !condition.Prefix && condition.ModRevision == 0
		exactHead = exactHead || condition.Key == head.Key && !condition.Prefix &&
			(condition.ModRevision == 0 || condition.ModRevision == predecessorRevision)
	}
	return childAbsent && exactHead
}

func validInterruptedStandbyCheckpointMutation(
	ref AttemptRef,
	actor workexecution.Identity,
	transaction workqueue.Change,
) bool {
	mutation := transaction.Mutations[0]
	if mutation.Type != keyvalue.MutationPut || len(mutation.Value) == 0 {
		return false
	}
	switch mutation.Key {
	case postgresReplicationStandbyRecoveryObservationKey(ref.WorkID, actor),
		postgresReplicationStandbyStopKey(ref.WorkID),
		postgresReplicationStandbyStoppedKey(ref.WorkID),
		postgresReplicationStandbyRemovalKey(ref.WorkID),
		postgresReplicationStandbyRemovedKey(ref.WorkID), postgresReplicationStandbyAccessRetirementKey(ref.WorkID),
		postgresReplicationStandbyAccessRetiredKey(ref.WorkID):
	default:
		return false
	}
	for _, condition := range transaction.Conditions {
		if condition.Key == mutation.Key && !condition.Prefix && condition.ModRevision == 0 {
			return true
		}
	}
	return false
}
