package backingchange

import (
	"context"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
)

func (repository *Repository) readPostgresReplicationWriterRecoveryDrain(
	ctx context.Context,
	ref AttemptRef,
	revision int64,
	scope *InterruptedPostgresReplicationWriterFence,
	at time.Time,
) error {
	headKey, receiptKey := postgresReplicationWriterRecoveryDrainHeadKey(
		ref.WorkID,
	), postgresReplicationWriterRecoveryDrainedKey(
		ref.WorkID,
	)
	rows, err := repository.readExact(ctx, revision, headKey, receiptKey)
	if err != nil {
		return err
	}
	defer keyvalue.ClearValues(rows)
	guard := []keyvalue.Condition{{Key: headKey}, {Key: receiptKey}}
	if rows[0] == nil {
		if rows[1] != nil {
			return invalidInterruptedPostgresReplicationWriterFence()
		}
		scope.Conditions, err = joinPostgresReplicationStandbyConditions(scope.Conditions, guard)
		return err
	}
	head, err := decode[storedPostgresReplicationWriterRecoveryDrainHead](
		postgresReplicationWriterRecoveryDrainHeadKind,
		rows[0],
		headKey,
		revision,
	)
	if err != nil || head.PriorRevision < 0 || head.PriorRevision >= rows[0].ModRevision {
		return invalidInterruptedPostgresReplicationWriterFence()
	}
	child, err := repository.openWriterRecoveryDrainRound(
		ctx,
		ref,
		revision,
		*scope,
		head.PriorRevision,
		rows[0].ModRevision,
		at,
	)
	if err != nil {
		return err
	}
	guard[0].ModRevision = child.grant.Revision
	scope.RecoveryDrainGrant, scope.RecoveryDrainGrantEvidence = &child.grant, child.evidence
	scope.Conditions, err = joinPostgresReplicationStandbyConditions(scope.Conditions, child.conditions, guard[:1])
	if err != nil {
		return err
	}
	if head.PriorRevision > 0 {
		parent, err := repository.openWriterRecoveryDrainRound(
			ctx,
			ref,
			revision,
			*scope,
			child.priorPredecessor,
			head.PriorRevision,
			child.grant.AdmittedAt,
		)
		if err != nil {
			return err
		}
		if parent.evidence != child.priorEvidence ||
			!validBridgeRetirementActor(ref.Executor, child.grant.Actor, parent.grant.Actor) ||
			child.grant.Preflight.ObservedAt.Before(parent.grant.ExpiresAt) ||
			!child.grant.Preflight.ContinuesIsolatedWriter(parent.grant.Preflight) {
			return invalidInterruptedPostgresReplicationWriterFence()
		}
		scope.RecoveryDrainPrior, scope.RecoveryDrainPriorEvidence = &parent.grant, parent.evidence
		scope.Conditions, err = joinPostgresReplicationStandbyConditions(scope.Conditions, parent.conditions)
		if err != nil {
			return err
		}
	}
	if rows[1] != nil {
		if err := scope.openWriterRecoveryDrained(ref, revision, rows[1], at); err != nil {
			return err
		}
		guard[1].ModRevision = rows[1].ModRevision
	}
	scope.Conditions, err = joinPostgresReplicationStandbyConditions(scope.Conditions, guard[1:])
	return err
}

type openedPostgresReplicationWriterRecoveryDrain struct {
	grant            change.PostgresReplicationWriterRecoveryDrainGrant
	evidence         workexecution.Input
	priorPredecessor int64
	priorEvidence    workexecution.Input
	conditions       []keyvalue.Condition
}

func (repository *Repository) openWriterRecoveryDrainRound(ctx context.Context, ref AttemptRef, revision int64,
	scope InterruptedPostgresReplicationWriterFence, predecessor, roundRevision int64, at time.Time,
) (openedPostgresReplicationWriterRecoveryDrain, error) {
	var zero openedPostgresReplicationWriterRecoveryDrain
	key := postgresReplicationWriterRecoveryDrainKey(ref.WorkID, predecessor)
	rows, err := repository.readExact(ctx, revision, key)
	if err != nil {
		return zero, err
	}
	defer keyvalue.ClearValues(rows)
	row := rows[0]
	saved, err := decode[storedPostgresReplicationWriterRecoveryDrain](
		postgresReplicationWriterRecoveryDrainKind,
		row,
		key,
		revision,
	)
	if err != nil || row.Version != 1 || row.ModRevision != roundRevision || saved.Forward != ref ||
		saved.Basis != scope.recoveryObservationBasis() || saved.Grant.PriorRevision != predecessor ||
		saved.Grant.Revision != 0 || saved.Grant.Replay || saved.Grant.AdmittedAt.After(at) ||
		!saved.Basis.admitsExecutorRevision(
			saved.Grant.Actor,
			saved.ExecutorRevision,
		) || saved.ExecutorRevision >= roundRevision ||
		saved.ExecutorRevision > scope.executorRevision ||
		!validBridgeRetirementActor(ref.Executor, scope.Replacement, saved.Grant.Actor) ||
		!validWriterRecoveryDrainPredecessor(saved) {
		return zero, invalidInterruptedPostgresReplicationWriterFence()
	}
	scope.Conditions = nil
	scope.Replacement, scope.executorRevision = saved.Grant.Actor, saved.ExecutorRevision
	scope.RecoveryObservation, scope.RecoveryObservationRevision = change.PostgresReplicationWriterFenceRecoveryObservation{}, 0
	if err := repository.readInterruptedPostgresReplicationWriterFenceRecoveryObservation(ctx, ref, revision, &scope, saved.Grant.AdmittedAt); err != nil {
		return zero, err
	}
	grant := saved.Grant
	grant.Revision, grant.Replay = roundRevision, true
	if scope.RecoveryObservationRevision == 0 || scope.RecoveryObservationRevision != grant.ObservationRevision ||
		scope.RecoveryObservationEvidence != grant.ObservationEvidence ||
		!scope.validWriterRecoveryDrainGrant(grant, scope.RecoveryObservation, scope.RecoveryObservationRecordedAt) {
		return zero, invalidInterruptedPostgresReplicationWriterFence()
	}
	return openedPostgresReplicationWriterRecoveryDrain{grant: grant, evidence: evidence(row.Value, saved.Basis.Plan),
		priorPredecessor: saved.PriorPredecessor, priorEvidence: saved.PriorEvidence,
		conditions: append(scope.Conditions, keyvalue.Condition{Key: key, ModRevision: roundRevision})}, nil
}

func validWriterRecoveryDrainPredecessor(saved storedPostgresReplicationWriterRecoveryDrain) bool {
	if saved.Grant.PriorRevision == 0 {
		return saved.PriorPredecessor == 0 && saved.PriorEvidence == (workexecution.Input{})
	}
	return saved.PriorPredecessor >= 0 && saved.PriorPredecessor < saved.Grant.PriorRevision &&
		saved.PriorEvidence.Validate() == nil && saved.PriorEvidence.ID == saved.Basis.Plan.ID
}
