package backingchange

import (
	"context"
	"slices"

	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
)

// ConfirmInterruptedPostgresReplicationWriterFenceRecoveryDelivery fences
// delivery of a read-only probe against the complete unobserved scope.
func (repository *Repository) ConfirmInterruptedPostgresReplicationWriterFenceRecoveryDelivery(ctx context.Context,
	scope InterruptedPostgresReplicationWriterFence, session []keyvalue.Condition,
) error {
	key := scope.recoveryObservationKey()
	grantKey := postgresReplicationWriterFenceKey(scope.Forward.WorkItemID)
	if scope.RecoveryObservationRevision != 0 || scope.Intent.FenceRevision != scope.FenceRevision ||
		scope.FenceRevision <= 0 || scope.servingEvidence.Validate() != nil ||
		scope.StandbyCreate.Revision <= 0 || scope.SlotReceiptRevision <= 0 ||
		!slices.Contains(scope.deliveryGuards, keyvalue.Condition{Key: grantKey, ModRevision: scope.Grant.Revision}) ||
		!slices.Contains(scope.deliveryGuards, keyvalue.Condition{Key: key}) ||
		!slices.Equal(scope.Conditions, scope.deliveryGuards) {
		return invalidInterruptedPostgresReplicationWriterFence()
	}
	guards, err := keyvalue.MergeExactGuards(scope.Conditions, session)
	if err != nil {
		return err
	}
	return repository.confirmGrantReplay(ctx, guards, keyvalue.MaximumDirectPostgresRestoreOperationsPerArm)
}

// CommitInterruptedPostgresReplicationWriterFenceRecoveryObservation commits
// only one prepared readback record or confirms its exact immutable replay.
func (repository *Repository) CommitInterruptedPostgresReplicationWriterFenceRecoveryObservation(ctx context.Context,
	prepared PreparedInterruptedPostgresReplicationWriterFenceRecoveryObservation, session []keyvalue.Condition,
) (int64, error) {
	defer keyvalue.ClearMutationValues(prepared.Change.Mutations)
	minimum := prepared.basis.latestRevision()
	guard := keyvalue.Condition{Key: prepared.key, ModRevision: prepared.ReplayRevision}
	if prepared.key == "" || minimum <= 0 || prepared.Evidence.Validate() != nil ||
		prepared.Evidence.ID != prepared.basis.Plan.ID || prepared.Evidence != prepared.sealedEvidence ||
		!slices.Equal(
			prepared.Change.Conditions,
			prepared.sealedGuards,
		) || !slices.Contains(prepared.Change.Conditions, guard) {
		return 0, invalidInterruptedPostgresReplicationWriterFence()
	}
	if prepared.ReplayRevision > 0 {
		if prepared.ReplayRevision <= minimum || len(prepared.Change.Mutations) != 0 {
			return 0, invalidInterruptedPostgresReplicationWriterFence()
		}
		guards, err := keyvalue.MergeExactGuards(prepared.Change.Conditions, session)
		if err != nil {
			return 0, err
		}
		if err := repository.confirmGrantReplay(
			ctx,
			guards,
			keyvalue.MaximumDirectPostgresRestoreOperationsPerArm,
		); err != nil {
			return 0, err
		}
		return prepared.ReplayRevision, nil
	}
	if len(prepared.Change.Mutations) != 1 {
		return 0, invalidInterruptedPostgresReplicationWriterFence()
	}
	mutation := prepared.Change.Mutations[0]
	if mutation.Type != keyvalue.MutationPut || mutation.Key != prepared.key || mutation.Prefix ||
		evidence(mutation.Value, prepared.basis.Plan) != prepared.Evidence {
		return 0, invalidInterruptedPostgresReplicationWriterFence()
	}
	result, err := repository.commitPostgresServingPublication(ctx, prepared.Change, session)
	keyvalue.ClearValues(result.FailureReads)
	if err != nil {
		return 0, err
	}
	if !result.Succeeded || result.Revision <= minimum {
		return 0, invalidInterruptedPostgresReplicationWriterFence()
	}
	return result.Revision, nil
}
