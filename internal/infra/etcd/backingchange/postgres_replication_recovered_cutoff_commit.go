package backingchange

import (
	"context"
	"slices"

	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

// CommitInterruptedPostgresReplicationCutoff commits only the four prepared
// cutoff writes or confirms the already recorded cutoff under exact guards.
func (repository *Repository) CommitInterruptedPostgresReplicationCutoff(ctx context.Context,
	prepared PreparedInterruptedPostgresReplicationCutoff, session []keyvalue.Condition,
) (int64, error) {
	defer keyvalue.ClearMutationValues(prepared.Change.Mutations)
	seal := prepared.seal
	minimum := prepared.Report.PriorRevision
	if seal.ref.validate() != nil || minimum <= 0 || !prepared.Report.Equal(seal.report) ||
		prepared.Receipt != seal.receipt || prepared.Evidence != seal.evidence || prepared.Evidence.Validate() != nil ||
		prepared.Evidence == prepared.Report.Reference || prepared.ReplayRevision != seal.replayRevision ||
		!slices.Equal(prepared.Change.Conditions, seal.guards) ||
		len(prepared.Change.Mutations) != len(seal.digests) {
		return 0, invalidInterruptedPostgresReplicationWriterFence()
	}
	guards, err := joinPostgresCredentialReadConditionsWithin(
		keyvalue.MaximumDirectPostgresRestoreOperationsPerArm, prepared.Change.Conditions, session)
	if err != nil {
		return 0, err
	}
	if prepared.ReplayRevision > 0 {
		if prepared.ReplayRevision <= minimum || len(prepared.Change.Mutations) != 0 {
			return 0, invalidInterruptedPostgresReplicationWriterFence()
		}
		if err := repository.confirmGrantReplay(ctx, guards, keyvalue.MaximumDirectPostgresRestoreOperationsPerArm); err != nil {
			return 0, err
		}
		return prepared.ReplayRevision, nil
	}
	if !prepared.hasExactRecoveredCutoffMutations() {
		return 0, invalidInterruptedPostgresReplicationWriterFence()
	}
	prepared.Change.Conditions = guards
	committed, err := repository.commitPostgresServingPublication(ctx, prepared.Change, nil)
	keyvalue.ClearValues(committed.FailureReads)
	if err != nil {
		return 0, err
	}
	if !committed.Succeeded || committed.Revision <= minimum {
		return 0, invalidInterruptedPostgresReplicationWriterFence()
	}
	return committed.Revision, nil
}

func (prepared PreparedInterruptedPostgresReplicationCutoff) hasExactRecoveredCutoffMutations() bool {
	ref, plan := prepared.seal.ref, prepared.Receipt.Effect.Plan
	keys := []string{
		workqueue.CheckpointKey(ref.AttemptID),
		StateKey(ref.WorkID),
		ReceiptKey(ref.WorkID, 2),
		postgresReplicationCutoffKey(ref.WorkID),
	}
	if len(prepared.Change.Mutations) != len(keys) {
		return false
	}
	for index, mutation := range prepared.Change.Mutations {
		if mutation.Type != keyvalue.MutationPut || mutation.Prefix || mutation.Key != keys[index] ||
			evidence(mutation.Value, plan) != prepared.seal.digests[index] {
			return false
		}
	}
	return prepared.seal.digests[len(keys)-1] == prepared.Evidence
}
