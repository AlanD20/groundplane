package backingchange

import (
	"context"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/backupruntime"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
)

// InterruptedPostgresReplicationStandby carries historical authority for
// inspecting an exact private standby under the replacement Agent's identity.
// The optional rows distinguish which forward effects may have occurred. None
// authorize another Create or Start.
type InterruptedPostgresReplicationStandby struct {
	InterruptedPostgresReplicationProtectedSource
	Create                        change.PostgresReplicationStandbyCreateGrant
	CreateEvidence                workexecution.Input
	Created                       change.PostgresReplicationStandbyCreatedObservation
	CreatedRevision               int64
	CreatedEvidence               workexecution.Input
	CreatedRecordedAt             time.Time
	Preparation                   change.PostgresReplicationStandbyPreparation
	Launch                        change.PostgresReplicationStandbyLaunch
	LaunchRevision                int64
	LaunchEvidence                workexecution.Input
	LaunchRecordedAt              time.Time
	LaunchExpiresAt               time.Time
	Startup                       change.PostgresReplicationStandbyObservation
	StartupRevision               int64
	StartupEvidence               workexecution.Input
	StartupRecordedAt             time.Time
	RecoveryObservation           change.PostgresReplicationStandbyRecoveryObservation
	RecoveryObservationRevision   int64
	RecoveryObservationEvidence   workexecution.Input
	recoveryObservationRecordedAt time.Time
	StandbyStopClaimed            bool
	StandbyRemovalClaimed         bool
}

// ReadInterruptedPostgresReplicationStandby opens only an unverified private
// standby after the original attempt's dispatch window. A VerifyCandidate
// receipt or any writer authority belongs to a later recovery path.
func (repository *Repository) ReadInterruptedPostgresReplicationStandby(ctx context.Context,
	ref AttemptRef, revision int64, actor workexecution.Identity, at time.Time,
) (InterruptedPostgresReplicationStandby, error) {
	var zero InterruptedPostgresReplicationStandby
	interrupted, err := repository.ReadPostgresReplicationInterruption(ctx, ref, revision, actor, at)
	if err != nil {
		return zero, err
	}
	if interrupted.Phase != PostgresReplicationInterruptedVerifyCandidate || interrupted.GrantRevision <= 0 ||
		interrupted.GrantRevision != interrupted.CheckpointRevision || at.Before(interrupted.Forward.Deadline) {
		return zero, invalidPostgresReplicationInterruptedStandby()
	}
	loaded, err := repository.load(ctx, ref, revision)
	if err != nil {
		return zero, err
	}
	seed, err := repository.readInterruptedPostgresReplicationStandbySeed(ctx, ref, loaded, interrupted, at)
	if err != nil {
		return zero, err
	}
	source, err := repository.readHistoricalPostgresReplicationProtectedSourceFromSeed(ctx, ref, loaded, seed, at)
	if err != nil {
		return zero, err
	}
	if source.SourceReceiptRevision <= source.Install.Revision || source.SourceReceiptEvidence.Validate() != nil ||
		source.ObservationRevision != 0 {
		return zero, invalidPostgresReplicationInterruptedStandby()
	}
	deadline := minPostgresReplicationBridgeDeadline(seed.Forward.Deadline, loaded.view.Work.Task.Task.Deadline)
	scope, err := repository.readInterruptedPostgresReplicationStandbyHistory(ctx, ref, revision, source, deadline, at)
	if err != nil {
		return zero, err
	}
	if err := repository.readInterruptedPostgresReplicationStandbyObservation(ctx, ref, revision, &scope, at); err != nil {
		return zero, err
	}
	if err := repository.bindInterruptedPostgresReplicationStandbyStopGuards(ctx, ref.WorkID, revision, &scope); err != nil {
		return zero, err
	}
	if err := repository.bindInterruptedPostgresReplicationStandbyRemovalGuards(ctx, ref.WorkID, revision, &scope); err != nil {
		return zero, err
	}
	return scope, nil
}

func (repository *Repository) readInterruptedPostgresReplicationStandbySeed(ctx context.Context,
	ref AttemptRef, loaded snapshot, interrupted PostgresReplicationInterruption, at time.Time,
) (InterruptedPostgresReplicationSeed, error) {
	var zero InterruptedPostgresReplicationSeed
	actor := interrupted.Replacement
	slot, err := repository.readOriginalPostgresReplicationSlotHistory(
		ctx,
		ref,
		loaded,
		actor,
		loaded.view.ExecutorRevision,
		at,
		postgresReplicationInterruptedStandbyExclusions(ref.WorkID, actor),
	)
	if err != nil {
		return zero, err
	}
	if slot.ReceiptRevision <= slot.Grant.Revision || slot.ReceiptEvidence.Validate() != nil {
		return zero, invalidPostgresReplicationInterruptedStandby()
	}
	slot.Conditions, err = joinPostgresReplicationStandbyConditions(interrupted.Conditions, slot.Conditions)
	if err != nil {
		return zero, err
	}
	seed, err := repository.readInterruptedPostgresReplicationSeedLaunch(ctx, ref, loaded, slot, at)
	if err != nil {
		return zero, err
	}
	if seed.SeedReceiptRevision <= seed.LaunchRevision || seed.SeedReceiptEvidence.Validate() != nil {
		return zero, invalidPostgresReplicationInterruptedStandby()
	}
	return seed, nil
}

func postgresReplicationStandbySuccessorKeys(workID string) []string {
	return []string{
		postgresReplicationVerifiedStandbyKey(workID), ReceiptKey(workID, 1), GrantKey(workID, 2),
		// Check the first durable authority in each later effect chain. Its
		// successor receipts require that authority and the same checkpoint.
		postgresReplicationWriterFenceKey(workID), postgresReplicationWriterDrainKey(workID),
		postgresReplicationCutoffKey(workID), postgresReplicationPrivatePromotionKey(workID),
		postgresReplicationPrivateShutdownKey(workID), postgresReplicationStorageTransferKey(workID),
		postgresReplicationEnableCandidateKey(workID), postgresReplicationServingCreateKey(workID),
		postgresReplicationServingStartKey(workID), postgresReplicationDirectEndpointKey(workID),
		postgresReplicationOriginalRetirementKey(workID), postgresReplicationReplacementRestartKey(workID),
		postgresReplicationPublicationKey(workID),
	}
}

func postgresReplicationInterruptedStandbyExclusions(workID string, actor workexecution.Identity) []string {
	keys := append(postgresReplicationStandbySuccessorKeys(workID), []string{
		postgresReplicationProtectedSourceUndoKey(
			workID,
		), postgresReplicationProtectedSourceContinuationHeadKey(workID),
		postgresReplicationProtectedSourceFilesRestoredKey(workID), postgresReplicationProtectedSourceReloadKey(workID),
		postgresReplicationProtectedSourceReloadRetryHeadKey(
			workID,
		), postgresReplicationProtectedSourceReloadedKey(workID),
		postgresReplicationProtectedSourceRoleRetirementKey(
			workID,
		), postgresReplicationProtectedSourceRoleRetirementRetryHeadKey(workID),
		postgresReplicationProtectedSourceRoleRetiredKey(
			workID,
		), postgresReplicationProtectedSourceTLSRetirementKey(workID),
		postgresReplicationProtectedSourceTLSRetirementRetryHeadKey(
			workID,
		), postgresReplicationProtectedSourceTLSRetiredKey(workID),
		postgresReplicationProtectedSourceSQLObservationKey(workID, actor),
		postgresReplicationWALRecoveryObservationKey(workID, actor), postgresReplicationWALUndoKey(workID),
		postgresReplicationWALRestoredKey(workID), postgresReplicationSeedRecoveryObservationKey(workID, actor),
	}...)
	keys = append(keys, postgresReplicationAdmittedSeedCustodyKeys(workID)...)
	keys = append(keys, postgresReplicationSlotCleanupKeys(workID)...)
	return append(keys, postgresReplicationBridgeCleanupKeys(workID)...)
}

func (repository *Repository) readInterruptedPostgresReplicationStandbyHistory(ctx context.Context,
	ref AttemptRef, revision int64, source InterruptedPostgresReplicationProtectedSource, deadline, at time.Time,
) (InterruptedPostgresReplicationStandby, error) {
	var zero InterruptedPostgresReplicationStandby
	keys := []string{
		postgresReplicationStandbyCreateKey(ref.WorkID), postgresReplicationStandbyCreatedKey(ref.WorkID),
		postgresReplicationStandbyLaunchKey(ref.WorkID), postgresReplicationStandbyObservationKey(ref.WorkID),
	}
	rows, err := repository.readExact(ctx, revision, keys...)
	if err != nil {
		return zero, err
	}
	defer keyvalue.ClearValues(rows)
	guards := make([]keyvalue.Condition, len(keys))
	previous := source.SourceReceiptRevision
	missing := false
	for index, row := range rows {
		guards[index].Key = keys[index]
		if row == nil && index != 0 {
			missing = true
			continue
		}
		if row == nil || missing || row.Key != keys[index] || row.Version != 1 ||
			row.ModRevision <= previous || row.ModRevision >= source.executorRevision {
			return zero, invalidPostgresReplicationInterruptedStandby()
		}
		guards[index].ModRevision, previous = row.ModRevision, row.ModRevision
	}
	result := InterruptedPostgresReplicationStandby{InterruptedPostgresReplicationProtectedSource: source}
	result.Conditions, err = joinPostgresReplicationStandbyConditions(result.Conditions, guards)
	if err != nil {
		return zero, err
	}
	create, err := result.openInterruptedStandbyCreate(ref, revision, rows[0], deadline, at)
	if err != nil {
		return zero, err
	}
	if rows[1] == nil {
		return result, nil
	}
	prepared, err := result.openInterruptedStandbyCreated(ref, revision, create, rows[1], deadline, at)
	if err != nil {
		return zero, err
	}
	if rows[2] == nil {
		return result, nil
	}
	launch, err := result.openInterruptedStandbyLaunch(ref, revision, prepared, rows[2], deadline, at)
	if err != nil {
		return zero, err
	}
	if rows[3] != nil {
		if err := result.openInterruptedStandbyStartup(ref, revision, launch, rows[3], deadline, at); err != nil {
			return zero, err
		}
	}
	return result, nil
}

func interruptedStandbyHistoricalTime(recordedAt, earliest, deadline, at time.Time) bool {
	return backupruntime.ValidBackupRuntimeInstant(recordedAt) && !recordedAt.Before(earliest) &&
		recordedAt.Before(deadline) && !recordedAt.After(at)
}

func invalidPostgresReplicationInterruptedStandby() error {
	return conflict(
		"PostgreSQL standby recovery requires an exact expired Create and protected source receipt before standby verification",
	)
}
