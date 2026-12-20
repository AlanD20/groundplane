package backingchange

import (
	"context"
	"strconv"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
)

const (
	postgresReplicationProtectedSourceTLSRetirementRetryHeadKind = "backing-change-postgres-replication-protected-source-tls-retirement-retry-head"
	postgresReplicationProtectedSourceTLSRetirementRetryKind     = "backing-change-postgres-replication-protected-source-tls-retirement-retry"
)

type storedPostgresReplicationProtectedSourceTLSRetirementRetryHead struct {
	Predecessor int64 `json:"predecessor"`
}

type storedPostgresReplicationProtectedSourceTLSRetirementRetry struct {
	Binding             postgresReplicationProtectedSourceTLSRetirementBinding      `json:"binding"`
	ExecutorRevision    int64                                                       `json:"executor_revision"`
	Prior               change.PostgresReplicationProtectedSourceTLSRetirementGrant `json:"prior"`
	PriorEvidence       workexecution.Input                                         `json:"prior_evidence"`
	PriorParent         int64                                                       `json:"prior_parent"`
	ObservationRevision int64                                                       `json:"observation_revision"`
	ObservationEvidence workexecution.Input                                         `json:"observation_evidence"`
	AdmittedAt          time.Time                                                   `json:"admitted_at"`
	ExpiresAt           time.Time                                                   `json:"expires_at"`
}

func postgresReplicationProtectedSourceTLSRetirementRetryHeadKey(workID string) string {
	return StateKey(workID) + "/postgres-replication-protected-source-tls-retirement-retry-head"
}

func postgresReplicationProtectedSourceTLSRetirementRetryKey(workID string, prior int64) string {
	return StateKey(
		workID,
	) + "/postgres-replication-protected-source-tls-retirement-retry/" + strconv.FormatInt(
		prior,
		10,
	)
}

func (repository *Repository) readProtectedSourceTLSRetirementRetryHistory(
	ctx context.Context,
	ref AttemptRef,
	revision int64,
	scope *InterruptedPostgresReplicationProtectedSourceTLSRetirement,
	at time.Time,
) error {
	headKey := postgresReplicationProtectedSourceTLSRetirementRetryHeadKey(ref.WorkID)
	rows, err := repository.readExact(ctx, revision, headKey)
	if err != nil {
		return err
	}
	defer keyvalue.ClearValues(rows)
	if row := rows[0]; row != nil {
		head, err := decode[storedPostgresReplicationProtectedSourceTLSRetirementRetryHead](
			postgresReplicationProtectedSourceTLSRetirementRetryHeadKind, row, headKey, revision)
		if err != nil || scope.TLSRetirement.Revision <= 0 ||
			head.Predecessor < scope.TLSRetirement.Revision || head.Predecessor >= row.ModRevision {
			return invalidPostgresReplicationProtectedSourceTLSRetirement()
		}
		if err := repository.openProtectedSourceTLSRetirementRetry(ctx, ref, revision, scope, head.Predecessor, row.ModRevision, at); err != nil {
			return err
		}
	}
	scope.Conditions, err = scope.replicationCleanupRecordGuard(scope.Conditions, headKey, rows[0])
	return err
}

func (repository *Repository) openProtectedSourceTLSRetirementRetry(
	ctx context.Context,
	ref AttemptRef,
	revision int64,
	scope *InterruptedPostgresReplicationProtectedSourceTLSRetirement,
	priorRevision, headRevision int64,
	at time.Time,
) error {
	retryKey := postgresReplicationProtectedSourceTLSRetirementRetryKey(ref.WorkID, priorRevision)
	rows, err := repository.readExact(ctx, revision, retryKey)
	if err != nil {
		return err
	}
	defer keyvalue.ClearValues(rows)
	row := rows[0]
	if row == nil || row.Version != 1 || row.ModRevision != headRevision {
		return invalidPostgresReplicationProtectedSourceTLSRetirement()
	}
	saved, err := decode[storedPostgresReplicationProtectedSourceTLSRetirementRetry](
		postgresReplicationProtectedSourceTLSRetirementRetryKind, row, retryKey, revision)
	actor := saved.Binding.Role.Source.Actor
	expected := scope.protectedSourceTLSRetirementBinding(ref, actor)
	if err != nil || saved.Binding != expected || !validBridgeRetirementActor(ref.Executor, scope.Replacement, actor) ||
		saved.Prior.Revision != priorRevision || saved.Prior.RoleRetired != scope.RoleRetired ||
		saved.Prior.RoleRetiredRevision != scope.RoleRetiredRevision || saved.Prior.RoleRetiredEvidence != scope.RoleRetiredEvidence ||
		saved.ExecutorRevision <= max(scope.Install.Revision, scope.SourceReceiptRevision) ||
		saved.ExecutorRevision >= saved.ObservationRevision || saved.ExecutorRevision > scope.executorRevision ||
		saved.AdmittedAt.After(at) || actor != scope.Replacement && at.Before(saved.ExpiresAt) {
		return invalidPostgresReplicationProtectedSourceTLSRetirement()
	}
	if err := repository.checkProtectedSourceTLSRetirementRetryPrior(ctx, ref, revision, scope, saved); err != nil {
		return err
	}
	observed, err := repository.readProtectedSourceTLSRetirementRecoveryObservation(ctx, ref, revision, *scope,
		saved.Prior, saved.PriorEvidence, actor, saved.AdmittedAt)
	if err != nil {
		return err
	}
	grant := newProtectedSourceTLSRetirementRetryGrant(
		saved.Prior,
		observed,
		actor,
		row.ModRevision,
		saved.AdmittedAt,
		saved.ExpiresAt,
		true,
	)
	if observed.Revision != saved.ObservationRevision || observed.Evidence != saved.ObservationEvidence ||
		observed.Revision <= priorRevision || grant.Validate(scope.Forward, scope.Receipt, scope.Install, scope.Reload, scope.RoleRetirement, scope.Replacement) != nil {
		return invalidPostgresReplicationProtectedSourceTLSRetirement()
	}
	scope.Conditions, err = scope.joinReplicationCleanupConditions(scope.Conditions, []keyvalue.Condition{
		{Key: retryKey, ModRevision: row.ModRevision}, observed.Condition,
	})
	if err != nil {
		return err
	}
	scope.TLSRetirement, scope.TLSRetirementEvidence = grant, evidence(row.Value, scope.Cutover.Plan)
	scope.TLSRetryPriorRevision = priorRevision
	scope.TLSRetryPrior, scope.TLSRetryPriorEvidence = saved.Prior, saved.PriorEvidence
	scope.TLSRetryObservation, scope.TLSRetryObservationRevision, scope.TLSRetryObservationEvidence = observed.Observation, observed.Revision, observed.Evidence
	return nil
}

func (repository *Repository) checkProtectedSourceTLSRetirementRetryPrior(
	ctx context.Context,
	ref AttemptRef,
	revision int64,
	scope *InterruptedPostgresReplicationProtectedSourceTLSRetirement,
	saved storedPostgresReplicationProtectedSourceTLSRetirementRetry,
) error {
	if saved.PriorParent == 0 {
		if !sameProtectedSourceTLSRetirementGrant(saved.Prior, scope.TLSRetirement) ||
			saved.PriorEvidence != scope.TLSRetirementEvidence {
			return invalidPostgresReplicationProtectedSourceTLSRetirement()
		}
		return nil
	}
	if saved.PriorParent < scope.TLSRetirement.Revision || saved.PriorParent >= saved.Prior.Revision {
		return invalidPostgresReplicationProtectedSourceTLSRetirement()
	}
	key := postgresReplicationProtectedSourceTLSRetirementRetryKey(ref.WorkID, saved.PriorParent)
	rows, err := repository.readExact(ctx, revision, key)
	if err != nil {
		return err
	}
	defer keyvalue.ClearValues(rows)
	row := rows[0]
	prior, err := decode[storedPostgresReplicationProtectedSourceTLSRetirementRetry](
		postgresReplicationProtectedSourceTLSRetirementRetryKind, row, key, revision)
	if err != nil || row.Version != 1 || row.ModRevision != saved.Prior.Revision ||
		evidence(row.Value, scope.Cutover.Plan) != saved.PriorEvidence ||
		prior.Binding.Role.Source.Actor != saved.Prior.Actor || prior.ObservationRevision != saved.Prior.RetryRevision ||
		prior.ObservationEvidence != saved.Prior.RetryEvidence ||
		!prior.AdmittedAt.Equal(saved.Prior.AdmittedAt) || !prior.ExpiresAt.Equal(saved.Prior.ExpiresAt) {
		return invalidPostgresReplicationProtectedSourceTLSRetirement()
	}
	observed, err := repository.readProtectedSourceTLSRetirementRecoveryObservation(ctx, ref, revision, *scope,
		prior.Prior, prior.PriorEvidence, prior.Binding.Role.Source.Actor, prior.AdmittedAt)
	if err != nil {
		return err
	}
	if observed.Revision != saved.Prior.RetryRevision || observed.Evidence != saved.Prior.RetryEvidence ||
		saved.Prior.Retry == nil || observed.Observation != *saved.Prior.Retry {
		return invalidPostgresReplicationProtectedSourceTLSRetirement()
	}
	scope.Conditions, err = scope.joinReplicationCleanupConditions(scope.Conditions, []keyvalue.Condition{
		{Key: key, ModRevision: row.ModRevision}, observed.Condition,
	})
	return err
}

func sameProtectedSourceTLSRetirementGrant(
	first, second change.PostgresReplicationProtectedSourceTLSRetirementGrant,
) bool {
	if (first.Retry == nil) != (second.Retry == nil) || first.Retry != nil && *first.Retry != *second.Retry {
		return false
	}
	first.Retry, second.Retry = nil, nil
	return first == second
}
