package backingchange

import (
	"context"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

func (basis postgresReplicationActivationBasis) historyKeys(workID string) [6]string {
	return [6]string{
		postgresReplicationPrivatePromotionObservationKey(workID),
		postgresReplicationPrivateShutdownObservationKey(workID),
		postgresReplicationStorageTransferObservationKey(workID),
		postgresReplicationServingCreatedKey(workID),
		postgresReplicationServingStartKey(workID),
		postgresReplicationServingStartedKey(workID),
	}
}

func (basis postgresReplicationActivationBasis) historyRevisions() [6]int64 {
	return [6]int64{basis.PromotionRevision, basis.ShutdownRevision, basis.StorageRevision, basis.CreatedRevision,
		basis.StartRevision, basis.StartedRevision}
}

func (repository *Repository) readRecoveredActivationHistory(ctx context.Context, ref AttemptRef, revision int64,
	basis postgresReplicationActivationBasis, plan workexecution.Input,
) ([6]workexecution.Input, []keyvalue.Condition, error) {
	var proof [6]workexecution.Input
	keys, revisions := basis.historyKeys(ref.WorkID), basis.historyRevisions()
	rows, err := repository.readExact(ctx, revision, keys[:]...)
	if err != nil {
		return proof, nil, err
	}
	defer keyvalue.ClearValues(rows)
	conditions := make([]keyvalue.Condition, len(keys))
	previous := basis.EnableRevision
	for index, row := range rows {
		if row == nil || row.Key != keys[index] || row.Version != 1 || row.ModRevision != revisions[index] ||
			row.ModRevision <= previous {
			return proof, nil, invalidPostgresReplicationEnableCandidate()
		}
		previous = row.ModRevision
		conditions[index] = keyvalue.Condition{Key: row.Key, ModRevision: row.ModRevision}
		proof[index] = evidence(row.Value, plan)
	}
	return proof, conditions, nil
}

func (repository *Repository) confirmRecoveredServingActivation(
	ctx context.Context,
	ref AttemptRef,
	revision int64,
	actor workexecution.Identity,
	session []keyvalue.Condition,
	startedRevision int64,
	startedEvidence workexecution.Input,
	observed executionplan.PostgresReplicationServingStarted,
	scopeSHA256 string,
	indexRow, receiptRow *keyvalue.KeyValue,
	at time.Time,
) (int64, change.Receipt, error) {
	var zero change.Receipt
	key := postgresReplicationEnableCandidateKey(ref.WorkID)
	saved, err := decode[storedPostgresReplicationEnableCandidate](
		postgresReplicationEnableCandidateKind,
		indexRow,
		key,
		revision,
	)
	if err != nil || saved.Recovery == nil || indexRow.Version != 1 ||
		receiptRow == nil || receiptRow.Version != 1 || receiptRow.ModRevision != indexRow.ModRevision ||
		saved.Attempt != ref || saved.Receipt.Proof != startedEvidence || saved.Basis.StartedRevision != startedRevision ||
		saved.Recovery.Actor != actor || saved.Recovery.Observed != observed || saved.Recovery.ScopeSHA256 != scopeSHA256 {
		return 0, zero, invalidPostgresReplicationEnableCandidate()
	}
	loaded, err := repository.load(ctx, ref, revision)
	if err != nil {
		return 0, zero, err
	}
	executor := workqueue.ExecutorKey(actor)
	rows, err := repository.readExact(ctx, revision, executor)
	if err != nil {
		return 0, zero, err
	}
	defer keyvalue.ClearValues(rows)
	if loaded.view.ExecutorRevision < saved.Recovery.ExecutorRevision {
		return 0, zero, invalidPostgresReplicationEnableCandidate()
	}
	if _, err := openPostgresCleanupExecutor(rows[0], executor, loaded.view.ExecutorRevision, actor); err != nil {
		return 0, zero, err
	}
	prepared, err := repository.replayPostgresReplicationEnableCandidate(ctx, ref, revision, saved, indexRow, at)
	if err != nil {
		return 0, zero, err
	}
	conditions, err := joinPostgresCredentialReadConditionsWithin(
		keyvalue.MaximumDirectPostgresRestoreOperationsPerArm, prepared.Change.Conditions, session,
		[]keyvalue.Condition{{Key: executor, ModRevision: loaded.view.ExecutorRevision}})
	if err != nil {
		return 0, zero, err
	}
	if err := repository.confirmGrantReplay(ctx, conditions, keyvalue.MaximumDirectPostgresRestoreOperationsPerArm); err != nil {
		return 0, zero, err
	}
	return prepared.ReplayRevision, prepared.Receipt, nil
}

func validateRecoveredServingActivationHistory(
	saved storedPostgresReplicationEnableCandidate,
	witness *keyvalue.KeyValue,
	rows []*keyvalue.KeyValue,
	created storedPostgresReplicationServingCreated,
	start storedPostgresReplicationServingStart,
	started storedPostgresReplicationServingStarted,
	revision int64,
	at time.Time,
) error {
	ref, recovery := saved.Attempt, saved.Recovery
	if !validBridgeRetirementActor(ref.Executor, recovery.Actor, recovery.Actor) ||
		recovery.ExecutorRevision <= 0 || recovery.ExecutorRevision >= witness.ModRevision ||
		!validPostgresReplicationProtectedSetupDigest(recovery.ScopeSHA256) || recovery.RecordedAt.After(at) {
		return invalidPostgresReplicationEnableCandidate()
	}
	for _, prior := range []*storedPostgresReplicationEffectRecovery{created.Recovery, start.Recovery, started.Recovery} {
		if prior != nil && !historicalPromotionRecoveryActor(ref.Executor, recovery.Actor, prior.Actor) {
			return invalidPostgresReplicationEnableCandidate()
		}
	}
	plan := saved.Receipt.Effect.Plan
	for index, row := range rows {
		if evidence(row.Value, plan) != recovery.History[index] {
			return invalidPostgresReplicationEnableCandidate()
		}
	}
	shutdown, err := decode[storedPostgresReplicationPrivateShutdownObservation](
		postgresReplicationPrivateShutdownObservationKind,
		rows[1],
		postgresReplicationPrivateShutdownObservationKey(ref.WorkID),
		revision,
	)
	if err != nil || shutdown.Attempt != ref {
		return invalidPostgresReplicationEnableCandidate()
	}
	grant := executionplan.PostgresReplicationServingStartGrant{
		Effect: saved.Receipt.Effect, Created: created.Observation, CreatedEvidence: start.CreatedEvidence,
		CreatedRevision: saved.Basis.CreatedRevision, AdmittedAt: start.AdmittedAt, ExpiresAt: start.ExpiresAt,
		Revision: saved.Basis.StartRevision, Replay: true,
	}
	if !validRecoveredServingActivationReadback(grant, shutdown.Observation, started.Observation,
		recovery.Observed, started.RecordedAt, recovery.RecordedAt) {
		return invalidPostgresReplicationEnableCandidate()
	}
	return nil
}
