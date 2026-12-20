package backingchange

import (
	"context"
	"time"

	"github.com/AlanD20/groundplane/internal/common/workexecution"

	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
)

// readProtectedSourceAfterStandbyAccessRetirement reopens a completed standby
// custody chain from its forward source receipt. It never uses the active
// standby reader, whose source absence check must remain strict while a
// standby can still own the private bridge, stage or replication access.
func (repository *Repository) readProtectedSourceAfterStandbyAccessRetirement(ctx context.Context,
	ref AttemptRef, loaded snapshot, source InterruptedPostgresReplicationProtectedSource, at time.Time,
) (InterruptedPostgresReplicationProtectedSource, error) {
	var zero InterruptedPostgresReplicationProtectedSource
	revision := loaded.view.Work.ReadRevision
	if source.SourceReceiptRevision <= source.Install.Revision || source.SourceReceiptEvidence.Validate() != nil {
		return zero, invalidPostgresReplicationStandbyAccessRetirement()
	}
	deadline := minPostgresReplicationBridgeDeadline(source.Forward.Deadline, loaded.view.Work.Task.Task.Deadline)
	standby, err := repository.readInterruptedPostgresReplicationStandbyHistory(
		ctx,
		ref,
		revision,
		source,
		deadline,
		at,
	)
	if err != nil {
		return zero, err
	}
	if err := repository.readInterruptedPostgresReplicationStandbyObservation(ctx, ref, revision, &standby, at); err != nil {
		return zero, err
	}
	if err := repository.bindInterruptedPostgresReplicationStandbyStopGuards(ctx, ref.WorkID, revision, &standby); err != nil {
		return zero, err
	}
	if err := repository.bindInterruptedPostgresReplicationStandbyRemovalGuards(ctx, ref.WorkID, revision, &standby); err != nil {
		return zero, err
	}
	removed, err := repository.readInterruptedStandbyRemoval(ctx, ref, revision, standby, at)
	if err != nil {
		return zero, err
	}
	retired, err := repository.readStandbyAccessRetirementFromRemoved(ctx, ref, revision, removed, at)
	if err != nil {
		return zero, err
	}
	if retired.AccessRetirement.Revision <= retired.RemovedRevision ||
		retired.AccessRetiredRevision <= retired.AccessRetirement.Revision ||
		retired.AccessRetiredEvidence.Validate() != nil ||
		retired.AccessRetiredEvidence.ID != source.Cutover.Plan.ID ||
		at.Before(retired.AccessRetiredRecordedAt) {
		return zero, invalidPostgresReplicationStandbyAccessRetirement()
	}
	source.Conditions, err = repository.requirePostgresReplicationProtectedSetupAbsenceWithin(
		ctx, revision, keyvalue.MaximumDirectPostgresRestoreOperationsPerArm, retired.Conditions,
		postgresReplicationStandbySuccessorKeys(ref.WorkID)...,
	)
	if err != nil {
		return zero, err
	}
	source.StandbyAccessRetiredRevision, source.StandbyAccessRetiredEvidence = retired.AccessRetiredRevision, retired.AccessRetiredEvidence
	source.standbyAccessRetiredActor = retired.AccessRetired.Actor
	source.standbyAccessRetiredObservedAt, source.standbyAccessRetiredRecordedAt = retired.AccessRetired.ObservedAt, retired.AccessRetiredRecordedAt
	if err := repository.readInterruptedPostgresReplicationProtectedSourceObservation(ctx, ref, revision, &source, at); err != nil {
		return zero, err
	}
	return source, nil
}

type postgresReplicationStandbyAccessHandoff struct {
	StandbyAccessRetiredRevision   int64
	StandbyAccessRetiredEvidence   workexecution.Input
	standbyAccessRetiredActor      workexecution.Identity
	standbyAccessRetiredObservedAt time.Time
	standbyAccessRetiredRecordedAt time.Time
}

func (scope postgresReplicationStandbyAccessHandoff) replicationCleanupGuardLimit() int {
	return replicationCleanupGuardLimit(scope.StandbyAccessRetiredRevision)
}

func replicationCleanupGuardLimit(standbyAccessRetiredRevision int64) int {
	if standbyAccessRetiredRevision > 0 {
		return keyvalue.MaximumDirectPostgresRestoreOperationsPerArm
	}
	return keyvalue.MaximumOperations
}

func (scope postgresReplicationStandbyAccessHandoff) joinReplicationCleanupConditions(
	groups ...[]keyvalue.Condition,
) ([]keyvalue.Condition, error) {
	return joinPostgresCredentialReadConditionsWithin(scope.replicationCleanupGuardLimit(), groups...)
}

func (scope postgresReplicationStandbyAccessHandoff) replicationCleanupRecordGuard(
	prior []keyvalue.Condition, key string, existing *keyvalue.KeyValue,
) ([]keyvalue.Condition, error) {
	return postgresReplicationStandbyGuardsWithin(scope.replicationCleanupGuardLimit(), prior, key, existing)
}
