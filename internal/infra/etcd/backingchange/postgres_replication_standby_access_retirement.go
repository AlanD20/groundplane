package backingchange

import (
	"context"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

const postgresReplicationStandbyAccessRetirementKind = "postgres-replication-standby-access-retirement"

type storedPostgresReplicationStandbyAccessRetirement struct {
	Forward          AttemptRef             `json:"forward"`
	Actor            workexecution.Identity `json:"actor"`
	ExecutorRevision int64                  `json:"executor_revision"`
	RemovedRevision  int64                  `json:"removed_revision"`
	RemovedEvidence  workexecution.Input    `json:"removed_evidence"`
	AdmittedAt       time.Time              `json:"admitted_at"`
	ExpiresAt        time.Time              `json:"expires_at"`
}

type InterruptedPostgresReplicationStandbyAccessRetirement struct {
	InterruptedPostgresReplicationStandbyRemoval
	AccessRetirement            change.PostgresReplicationStandbyAccessRetirementGrant
	AccessRetirementEvidence    workexecution.Input
	AccessRetired               change.PostgresReplicationStandbyAccessRetired
	AccessRetiredRevision       int64
	AccessRetiredEvidence       workexecution.Input
	AccessRetiredRecordedAt     time.Time
	AccessRetryPrior            change.PostgresReplicationStandbyAccessRetirementGrant
	AccessRetryPriorEvidence    workexecution.Input
	originalAccessGrantRevision int64
	originalAccessGrantEvidence workexecution.Input
}

type PreparedInterruptedPostgresReplicationStandbyAccessRetirement struct {
	Change         workqueue.Change
	Grant          change.PostgresReplicationStandbyAccessRetirementGrant
	Evidence       workexecution.Input
	ReplayRevision int64
}

func postgresReplicationStandbyAccessRetirementKey(workID string) string {
	return StateKey(workID) + "/postgres-replication-standby-access-retirement"
}

// ReadInterruptedPostgresReplicationStandbyAccessRetirement reopens the exact
// removed standby and the original access-volume ownership still in custody.
func (repository *Repository) ReadInterruptedPostgresReplicationStandbyAccessRetirement(ctx context.Context,
	ref AttemptRef, revision int64, actor workexecution.Identity, at time.Time,
) (InterruptedPostgresReplicationStandbyAccessRetirement, error) {
	removed, err := repository.ReadInterruptedPostgresReplicationStandbyRemoval(ctx, ref, revision, actor, at)
	if err != nil {
		return InterruptedPostgresReplicationStandbyAccessRetirement{}, err
	}
	return repository.readStandbyAccessRetirementFromRemoved(ctx, ref, revision, removed, at)
}

func (repository *Repository) readStandbyAccessRetirementFromRemoved(ctx context.Context,
	ref AttemptRef, revision int64, removed InterruptedPostgresReplicationStandbyRemoval, at time.Time,
) (InterruptedPostgresReplicationStandbyAccessRetirement, error) {
	var zero InterruptedPostgresReplicationStandbyAccessRetirement
	if removed.RemovalGrant.Revision <= 0 || removed.RemovedRevision <= removed.RemovalGrant.Revision ||
		removed.RemovedEvidence.Validate() != nil || at.Before(removed.removedRecordedAt) || at.Before(removed.RemovalGrant.ExpiresAt) {
		return zero, invalidPostgresReplicationStandbyAccessRetirement()
	}
	key, retiredKey := postgresReplicationStandbyAccessRetirementKey(
		ref.WorkID,
	), postgresReplicationStandbyAccessRetiredKey(
		ref.WorkID,
	)
	rows, err := repository.readExact(ctx, revision, key, retiredKey)
	if err != nil {
		return zero, err
	}
	defer keyvalue.ClearValues(rows)
	scope := InterruptedPostgresReplicationStandbyAccessRetirement{
		InterruptedPostgresReplicationStandbyRemoval: removed,
	}
	if row := rows[0]; row != nil {
		if err := scope.openStandbyAccessRetirement(ref, revision, row, at); err != nil {
			return zero, err
		}
	}
	scope.Conditions, err = joinPostgresReplicationStandbyConditions(scope.Conditions, []keyvalue.Condition{
		{Key: key, ModRevision: scope.AccessRetirement.Revision},
	})
	if err != nil {
		return zero, err
	}
	if err := repository.readStandbyAccessRetirementRetry(ctx, ref, revision, &scope, at); err != nil {
		return zero, err
	}
	if row := rows[1]; row != nil {
		if err := scope.openStandbyAccessRetired(ref, revision, row, at); err != nil {
			return zero, err
		}
	}
	scope.Conditions, err = joinPostgresReplicationStandbyConditions(scope.Conditions, []keyvalue.Condition{
		{Key: retiredKey, ModRevision: scope.AccessRetiredRevision},
	})
	return scope, err
}

func (scope *InterruptedPostgresReplicationStandbyAccessRetirement) openStandbyAccessRetirement(
	ref AttemptRef, revision int64, row *keyvalue.KeyValue, at time.Time,
) error {
	saved, err := decode[storedPostgresReplicationStandbyAccessRetirement](
		postgresReplicationStandbyAccessRetirementKind,
		row,
		postgresReplicationStandbyAccessRetirementKey(ref.WorkID),
		revision,
	)
	if err != nil || row.Version != 1 || row.ModRevision <= scope.RemovedRevision || saved.Forward != ref ||
		saved.RemovedRevision != scope.RemovedRevision || saved.RemovedEvidence != scope.RemovedEvidence ||
		!validBridgeRetirementActor(ref.Executor, scope.Replacement, saved.Actor) ||
		!validBridgeRetirementActor(ref.Executor, saved.Actor, scope.Removed.Actor) ||
		!validPostgresReplicationSlotRetirementSession(
			scope.InterruptedPostgresReplicationSlot,
			saved.Actor,
			saved.ExecutorRevision,
			row.ModRevision,
		) ||
		saved.Actor != scope.Removed.Actor && saved.ExecutorRevision <= scope.RemovedRevision ||
		saved.AdmittedAt.Before(scope.removedRecordedAt) || saved.AdmittedAt.After(at) ||
		saved.Actor != scope.Replacement && at.Before(saved.ExpiresAt) ||
		!saved.ExpiresAt.Equal(saved.AdmittedAt.Add(change.PostgresReplicationStandbyAccessRetirementWindow)) {
		return invalidPostgresReplicationStandbyAccessRetirement()
	}
	grant := change.PostgresReplicationStandbyAccessRetirementGrant{
		Removed: scope.Removed, RemovedRevision: scope.RemovedRevision, RemovedEvidence: scope.RemovedEvidence,
		Actor: saved.Actor, Revision: row.ModRevision, AdmittedAt: saved.AdmittedAt, ExpiresAt: saved.ExpiresAt, Replay: true,
	}
	if !scope.validStandbyAccessRetirementGrant(grant, scope.Replacement) {
		return invalidPostgresReplicationStandbyAccessRetirement()
	}
	scope.AccessRetirement, scope.AccessRetirementEvidence = grant, evidence(row.Value, scope.Cutover.Plan)
	return nil
}

// PrepareInterruptedPostgresReplicationStandbyAccessRetirement grants one
// removal of the exact stopped candidate's access volume. Replay can only
// read back the effects of the existing grant.
func (repository *Repository) PrepareInterruptedPostgresReplicationStandbyAccessRetirement(ctx context.Context,
	ref AttemptRef, revision int64, actor workexecution.Identity, removedRevision int64, at time.Time,
) (PreparedInterruptedPostgresReplicationStandbyAccessRetirement, error) {
	var zero PreparedInterruptedPostgresReplicationStandbyAccessRetirement
	scope, err := repository.ReadInterruptedPostgresReplicationStandbyAccessRetirement(ctx, ref, revision, actor, at)
	if err != nil {
		return zero, err
	}
	if removedRevision != scope.RemovedRevision ||
		len(scope.Conditions) > keyvalue.MaximumDirectPostgresRestoreOperationsPerArm {
		return zero, invalidPostgresReplicationStandbyAccessRetirement()
	}
	result := PreparedInterruptedPostgresReplicationStandbyAccessRetirement{
		Change: workqueue.Change{Conditions: scope.Conditions},
	}
	if scope.AccessRetirement.Revision > 0 {
		result.Grant, result.Evidence, result.ReplayRevision = scope.AccessRetirement, scope.AccessRetirementEvidence, scope.AccessRetirement.Revision
		return result, nil
	}
	grant := change.PostgresReplicationStandbyAccessRetirementGrant{
		Removed: scope.Removed, RemovedRevision: scope.RemovedRevision, RemovedEvidence: scope.RemovedEvidence,
		Actor: actor, AdmittedAt: at, ExpiresAt: at.Add(change.PostgresReplicationStandbyAccessRetirementWindow),
	}
	prospective := grant
	prospective.Revision = revision + 1
	if !scope.validStandbyAccessRetirementGrant(prospective, actor) {
		return zero, invalidPostgresReplicationStandbyAccessRetirement()
	}
	raw, err := encode(postgresReplicationStandbyAccessRetirementKind, storedPostgresReplicationStandbyAccessRetirement{
		Forward: ref, Actor: actor, ExecutorRevision: scope.executorRevision,
		RemovedRevision: removedRevision, RemovedEvidence: scope.RemovedEvidence, AdmittedAt: at, ExpiresAt: grant.ExpiresAt,
	})
	if err != nil {
		return zero, err
	}
	result.Grant, result.Evidence = grant, evidence(raw, scope.Cutover.Plan)
	result.Change.Mutations = []keyvalue.Mutation{
		{Type: keyvalue.MutationPut, Key: postgresReplicationStandbyAccessRetirementKey(ref.WorkID), Value: raw},
	}
	return result, nil
}

func (scope InterruptedPostgresReplicationStandbyAccessRetirement) validStandbyAccessRetirementGrant(
	grant change.PostgresReplicationStandbyAccessRetirementGrant, actor workexecution.Identity,
) bool {
	return grant.Validate(
		scope.RemovalGrant,
		scope.Forward,
		scope.Create,
		scope.Created,
		scope.CreatedRevision,
		scope.Launch,
		scope.LaunchRevision,
		actor,
	) == nil
}

func invalidPostgresReplicationStandbyAccessRetirement() error {
	return conflict(
		"PostgreSQL standby access retirement requires verified candidate removal and its exact owned access volume",
	)
}
