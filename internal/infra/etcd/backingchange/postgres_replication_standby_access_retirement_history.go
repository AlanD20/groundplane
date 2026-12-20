package backingchange

import (
	"context"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
)

func (repository *Repository) readStandbyAccessRetirementRetry(ctx context.Context, ref AttemptRef, revision int64,
	scope *InterruptedPostgresReplicationStandbyAccessRetirement, at time.Time,
) error {
	key := postgresReplicationStandbyAccessRetirementRetryHeadKey(ref.WorkID)
	rows, err := repository.readExact(ctx, revision, key)
	if err != nil {
		return err
	}
	defer keyvalue.ClearValues(rows)
	scope.originalAccessGrantRevision, scope.originalAccessGrantEvidence = scope.AccessRetirement.Revision, scope.AccessRetirementEvidence
	guard := keyvalue.Condition{Key: key}
	if headRow := rows[0]; headRow != nil {
		head, err := decode[storedStandbyAccessRetirementRetryHead](
			postgresReplicationStandbyAccessRetirementRetryHeadKind,
			headRow,
			key,
			revision,
		)
		if err != nil || scope.originalAccessGrantRevision <= 0 ||
			head.PriorRevision < scope.originalAccessGrantRevision ||
			head.PriorRevision >= headRow.ModRevision {
			return invalidPostgresReplicationStandbyAccessRetirement()
		}
		if err := repository.openStandbyAccessRetryHead(ctx, ref, revision, scope, head.PriorRevision, headRow.ModRevision, at); err != nil {
			return err
		}
		guard.ModRevision = headRow.ModRevision
	}
	scope.Conditions, err = joinPostgresReplicationStandbyConditions(scope.Conditions, []keyvalue.Condition{guard})
	return err
}

func (repository *Repository) openStandbyAccessRetryHead(ctx context.Context, ref AttemptRef, revision int64,
	scope *InterruptedPostgresReplicationStandbyAccessRetirement, priorRevision, headRevision int64, at time.Time,
) error {
	key := postgresReplicationStandbyAccessRetirementRetryKey(ref.WorkID, priorRevision)
	rows, err := repository.readExact(ctx, revision, key)
	if err != nil {
		return err
	}
	defer keyvalue.ClearValues(rows)
	row := rows[0]
	stored, err := scope.openStandbyAccessRetry(ref, revision, row, priorRevision, headRevision, at)
	if err != nil {
		return err
	}
	if err := repository.checkStandbyAccessRetryPrior(ctx, ref, revision, scope, stored); err != nil {
		return err
	}
	proof := evidence(row.Value, scope.Cutover.Plan)
	grant := stored.grant(row.ModRevision, proof, true)
	if !scope.validStandbyAccessRetirementGrant(grant, scope.Replacement) {
		return invalidPostgresReplicationStandbyAccessRetirement()
	}
	scope.Conditions, err = joinPostgresReplicationStandbyConditions(
		scope.Conditions,
		[]keyvalue.Condition{{Key: key, ModRevision: row.ModRevision}},
	)
	if err != nil {
		return err
	}
	scope.AccessRetryPrior, scope.AccessRetryPriorEvidence = stored.Prior, stored.PriorEvidence
	scope.AccessRetirement, scope.AccessRetirementEvidence = grant, proof
	return nil
}

func (scope InterruptedPostgresReplicationStandbyAccessRetirement) openStandbyAccessRetry(
	ref AttemptRef,
	revision int64,
	row *keyvalue.KeyValue,
	priorRevision, replayRevision int64,
	at time.Time,
) (storedStandbyAccessRetirementRetry, error) {
	var zero storedStandbyAccessRetirementRetry
	saved, err := decode[storedStandbyAccessRetirementRetry](postgresReplicationStandbyAccessRetirementRetryKind,
		row, postgresReplicationStandbyAccessRetirementRetryKey(ref.WorkID, priorRevision), revision)
	actor := saved.Observation.Actor
	if err != nil || row.Version != 1 || row.ModRevision != replayRevision || saved.Forward != ref ||
		saved.OriginalGrantRevision != scope.originalAccessGrantRevision || saved.OriginalGrantEvidence != scope.originalAccessGrantEvidence ||
		saved.Prior.Revision != priorRevision || priorRevision >= row.ModRevision || saved.Prior.RemovedRevision != scope.RemovedRevision ||
		saved.Prior.RemovedEvidence != scope.RemovedEvidence || saved.Prior.Removed != scope.Removed ||
		!validBridgeRetirementActor(ref.Executor, scope.Replacement, actor) ||
		!validPostgresReplicationSlotRetirementSession(
			scope.InterruptedPostgresReplicationSlot,
			actor,
			saved.ExecutorRevision,
			row.ModRevision,
		) ||
		actor != saved.Prior.Actor && saved.ExecutorRevision <= priorRevision ||
		saved.AdmittedAt.After(at) || actor != scope.Replacement && at.Before(saved.ExpiresAt) ||
		!saved.ExpiresAt.Equal(saved.AdmittedAt.Add(change.PostgresReplicationStandbyAccessRetirementWindow)) ||
		!scope.validStandbyAccessRetryObservation(saved.Prior, saved.Observation, actor, saved.AdmittedAt) {
		return zero, invalidPostgresReplicationStandbyAccessRetirement()
	}
	return saved, nil
}

func (repository *Repository) checkStandbyAccessRetryPrior(ctx context.Context, ref AttemptRef, revision int64,
	scope *InterruptedPostgresReplicationStandbyAccessRetirement, saved storedStandbyAccessRetirementRetry,
) error {
	prior := saved.Prior
	if prior.Retry == nil {
		if prior != scope.AccessRetirement || saved.PriorEvidence != scope.AccessRetirementEvidence {
			return invalidPostgresReplicationStandbyAccessRetirement()
		}
		return nil
	}
	parent := prior.Retry.PreviousGrantRevision
	if parent < scope.originalAccessGrantRevision || parent >= prior.Revision ||
		saved.PriorEvidence != prior.RetryEvidence {
		return invalidPostgresReplicationStandbyAccessRetirement()
	}
	key := postgresReplicationStandbyAccessRetirementRetryKey(ref.WorkID, parent)
	rows, err := repository.readExact(ctx, revision, key)
	if err != nil {
		return err
	}
	defer keyvalue.ClearValues(rows)
	row := rows[0]
	predecessor, err := scope.openStandbyAccessRetry(ref, revision, row, parent, prior.Revision, saved.AdmittedAt)
	if err != nil {
		return err
	}
	proof := evidence(row.Value, scope.Cutover.Plan)
	grant := predecessor.grant(row.ModRevision, proof, true)
	if !sameStandbyAccessRetirementGrant(grant, prior) || proof != saved.PriorEvidence {
		return invalidPostgresReplicationStandbyAccessRetirement()
	}
	scope.Conditions, err = joinPostgresReplicationStandbyConditions(
		scope.Conditions,
		[]keyvalue.Condition{{Key: key, ModRevision: row.ModRevision}},
	)
	return err
}

func sameStandbyAccessRetirementGrant(a, b change.PostgresReplicationStandbyAccessRetirementGrant) bool {
	if (a.Retry == nil) != (b.Retry == nil) || a.Retry != nil && *a.Retry != *b.Retry {
		return false
	}
	a.Retry, b.Retry = nil, nil
	return a == b
}
