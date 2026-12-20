package backingchange

import (
	"context"
	"slices"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
)

type postgresWriterRecoveryDrainSeal struct {
	ref            AttemptRef
	minimum        int64
	replayRevision int64
	proof          workexecution.Input
	guards         []keyvalue.Condition
	digests        []workexecution.Input
	grant          change.PostgresReplicationWriterRecoveryDrainGrant
	receipt        *change.PostgresReplicationWriterRecoveryDrainReceipt
}

func (prepared *PreparedInterruptedPostgresReplicationWriterRecoveryDrain) sealWriterRecoveryDrain(
	ref AttemptRef, priorRevision, observationRevision int64,
) {
	seal := postgresWriterRecoveryDrainSeal{ref: ref, minimum: max(priorRevision, observationRevision),
		replayRevision: prepared.ReplayRevision, proof: prepared.Evidence, guards: slices.Clone(prepared.Change.Conditions),
		grant: prepared.Grant}
	seal.grant.Preflight.Backends = slices.Clone(seal.grant.Preflight.Backends)
	if prepared.Receipt != nil {
		copy := *prepared.Receipt
		copy.Observed.Backends = slices.Clone(copy.Observed.Backends)
		seal.receipt = &copy
	}
	for _, mutation := range prepared.Change.Mutations {
		seal.digests = append(seal.digests, evidence(mutation.Value, prepared.Evidence))
	}
	prepared.seal = seal
}

// CommitInterruptedPostgresReplicationWriterRecoveryDrain commits exactly a
// prepared census round and its head or its positive drained receipt.
func (repository *Repository) CommitInterruptedPostgresReplicationWriterRecoveryDrain(ctx context.Context,
	prepared PreparedInterruptedPostgresReplicationWriterRecoveryDrain, session []keyvalue.Condition,
) (int64, error) {
	defer keyvalue.ClearMutationValues(prepared.Change.Mutations)
	seal := prepared.seal
	if seal.ref.validate() != nil || seal.minimum <= 0 ||
		prepared.ReplayRevision != seal.replayRevision || prepared.Evidence != seal.proof || prepared.Evidence.Validate() != nil ||
		!slices.Equal(prepared.Change.Conditions, seal.guards) ||
		!sameWriterRecoveryDrainGrant(prepared.Grant, seal.grant) ||
		!equalSealedRecoveryDrainReceipt(prepared.Receipt, seal.receipt) ||
		len(prepared.Change.Mutations) != len(seal.digests) {
		return 0, invalidInterruptedPostgresReplicationWriterFence()
	}
	if prepared.ReplayRevision > 0 {
		if prepared.ReplayRevision <= seal.minimum || len(prepared.Change.Mutations) != 0 || !prepared.Grant.Replay {
			return 0, invalidInterruptedPostgresReplicationWriterFence()
		}
		guards, err := joinPostgresReplicationStandbyConditions(prepared.Change.Conditions, session)
		if err != nil {
			return 0, err
		}
		if err := repository.confirmGrantReplay(ctx, guards, keyvalue.MaximumDirectPostgresRestoreOperationsPerArm); err != nil {
			return 0, err
		}
		return prepared.ReplayRevision, nil
	}
	if !prepared.hasExactWriterRecoveryDrainMutations() {
		return 0, invalidInterruptedPostgresReplicationWriterFence()
	}
	committed, err := repository.commitPostgresServingPublication(ctx, prepared.Change, session)
	keyvalue.ClearValues(committed.FailureReads)
	if err != nil {
		return 0, err
	}
	if !committed.Succeeded || committed.Revision <= seal.minimum {
		return 0, invalidInterruptedPostgresReplicationWriterFence()
	}
	return committed.Revision, nil
}

func (prepared PreparedInterruptedPostgresReplicationWriterRecoveryDrain) hasExactWriterRecoveryDrainMutations() bool {
	workID := prepared.seal.ref.WorkID
	keys := []string{postgresReplicationWriterRecoveryDrainKey(workID, prepared.Grant.PriorRevision),
		postgresReplicationWriterRecoveryDrainHeadKey(workID)}
	if prepared.Receipt != nil {
		keys = []string{postgresReplicationWriterRecoveryDrainedKey(workID)}
	}
	if len(prepared.Change.Mutations) != len(keys) {
		return false
	}
	for index, mutation := range prepared.Change.Mutations {
		if mutation.Type != keyvalue.MutationPut || mutation.Prefix || mutation.Key != keys[index] ||
			evidence(mutation.Value, prepared.Evidence) != prepared.seal.digests[index] {
			return false
		}
	}
	return prepared.seal.digests[0] == prepared.Evidence
}

func equalSealedRecoveryDrainReceipt(left, right *change.PostgresReplicationWriterRecoveryDrainReceipt) bool {
	if left == nil || right == nil {
		return left == right
	}
	return left.Equal(*right)
}
