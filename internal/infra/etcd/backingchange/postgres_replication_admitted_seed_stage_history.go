package backingchange

import (
	"context"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
)

func (repository *Repository) readAdmittedSeedStageRetirementHistory(
	ctx context.Context,
	ref AttemptRef,
	revision int64,
	seed InterruptedPostgresReplicationSeed,
	at time.Time,
) (InterruptedPostgresReplicationAdmittedSeedStage, error) {
	var zero InterruptedPostgresReplicationAdmittedSeedStage
	scope := InterruptedPostgresReplicationAdmittedSeedStage{InterruptedPostgresReplicationSeed: seed}
	grantKey, retiredKey := postgresReplicationAdmittedSeedStageKey(
		ref.WorkID,
	), postgresReplicationAdmittedSeedStageRetiredKey(
		ref.WorkID,
	)
	rows, err := repository.readExact(ctx, revision, grantKey, retiredKey)
	if err != nil {
		return zero, err
	}
	defer keyvalue.ClearValues(rows)
	guards := []keyvalue.Condition{{Key: grantKey}, {Key: retiredKey}}
	if row := rows[0]; row != nil {
		if err := openAdmittedSeedStageGrant(ref, revision, &scope, row, at); err != nil {
			return zero, err
		}
		guards[0].ModRevision = row.ModRevision
	}
	if row := rows[1]; row != nil {
		if err := openAdmittedSeedStageRetired(ref, revision, &scope, row, at); err != nil {
			return zero, err
		}
		guards[1].ModRevision = row.ModRevision
	}
	scope.Conditions, err = scope.joinReplicationCleanupConditions(scope.Conditions, guards)
	if err != nil {
		return zero, err
	}
	scope.Binding.Conditions = scope.Conditions
	slot := &scope.InterruptedPostgresReplicationSlot
	slot.SeedStageRetiredRevision = scope.RetiredRevision
	slot.admittedSeedRetiredEvidence = scope.RetiredEvidence
	slot.admittedSeedRetiredActor = scope.Retired.Actor
	slot.admittedSeedRetiredObservedAt = scope.Retired.ObservedAt
	slot.admittedSeedRetiredRecordedAt = scope.retiredRecordedAt
	return scope, nil
}

func openAdmittedSeedStageGrant(ref AttemptRef, revision int64, scope *InterruptedPostgresReplicationAdmittedSeedStage,
	row *keyvalue.KeyValue, at time.Time,
) error {
	saved, err := decode[storedPostgresReplicationAdmittedSeedStage](postgresReplicationAdmittedSeedStageKind,
		row, postgresReplicationAdmittedSeedStageKey(ref.WorkID), revision)
	if err != nil || row.Version != 1 || saved.Forward != ref || saved.LaunchEvidence != scope.LaunchEvidence ||
		saved.HelperRemovedEvidence != scope.SeedHelperRetiredEvidence || saved.SlotAbsenceEvidence != scope.SlotAbsenceEvidence ||
		!validBridgeRetirementActor(ref.Executor, scope.Replacement, saved.Actor) ||
		!validPostgresReplicationSlotRetirementSession(
			scope.InterruptedPostgresReplicationSlot,
			saved.Actor,
			saved.ExecutorRevision,
			row.ModRevision,
		) {
		return invalidPostgresReplicationAdmittedSeedStage()
	}
	grant := change.PostgresReplicationAdmittedSeedStageGrant{Observation: saved.Observation, Actor: saved.Actor,
		Revision: row.ModRevision, AdmittedAt: saved.AdmittedAt, ExpiresAt: saved.ExpiresAt, Replay: true}
	if !matchesAdmittedSeedStageGrant(*scope, grant, scope.Replacement, at) {
		return invalidPostgresReplicationAdmittedSeedStage()
	}
	scope.Grant, scope.GrantEvidence = grant, evidence(row.Value, scope.Cutover.Plan)
	return nil
}

func openAdmittedSeedStageRetired(
	ref AttemptRef,
	revision int64,
	scope *InterruptedPostgresReplicationAdmittedSeedStage,
	row *keyvalue.KeyValue,
	at time.Time,
) error {
	saved, err := decode[storedPostgresReplicationAdmittedSeedStageRetired](
		postgresReplicationAdmittedSeedStageRetiredKind,
		row,
		postgresReplicationAdmittedSeedStageRetiredKey(ref.WorkID),
		revision,
	)
	if err != nil || row.Version != 1 || row.ModRevision <= scope.Grant.Revision || saved.Forward != ref ||
		saved.GrantEvidence != scope.GrantEvidence || !validBridgeRetirementActor(ref.Executor, scope.Replacement, saved.Retired.Actor) ||
		!validPostgresReplicationSlotRetirementSession(
			scope.InterruptedPostgresReplicationSlot,
			saved.Retired.Actor,
			saved.ExecutorRevision,
			row.ModRevision,
		) ||
		saved.RecordedAt.After(
			at,
		) || !matchesAdmittedSeedStageRetired(*scope, saved.Retired, saved.Retired.Actor, saved.RecordedAt) {
		return invalidPostgresReplicationAdmittedSeedStage()
	}
	scope.Retired, scope.RetiredRevision, scope.RetiredEvidence = saved.Retired, row.ModRevision, evidence(
		row.Value,
		scope.Cutover.Plan,
	)
	scope.retiredRecordedAt = saved.RecordedAt
	return nil
}
