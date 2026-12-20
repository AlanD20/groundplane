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
	postgresReplicationProtectedSourceRoleRetirementRetryHeadKind = "backing-change-postgres-replication-protected-source-role-retirement-retry-head"
	postgresReplicationProtectedSourceRoleRetirementRetryKind     = "backing-change-postgres-replication-protected-source-role-retirement-retry"
)

type storedPostgresReplicationProtectedSourceRoleRetirementRetryHead struct {
	Predecessor int64 `json:"predecessor"`
}

type storedPostgresReplicationProtectedSourceRoleRetirementRetry struct {
	Binding             postgresReplicationProtectedSourceRoleRetirementBinding      `json:"binding"`
	ExecutorRevision    int64                                                        `json:"executor_revision"`
	Prior               change.PostgresReplicationProtectedSourceRoleRetirementGrant `json:"prior"`
	PriorEvidence       workexecution.Input                                          `json:"prior_evidence"`
	PriorParent         int64                                                        `json:"prior_parent"`
	ObservationRevision int64                                                        `json:"observation_revision"`
	ObservationEvidence workexecution.Input                                          `json:"observation_evidence"`
	AdmittedAt          time.Time                                                    `json:"admitted_at"`
	ExpiresAt           time.Time                                                    `json:"expires_at"`
}

func postgresReplicationProtectedSourceRoleRetirementRetryHeadKey(workID string) string {
	return StateKey(workID) + "/postgres-replication-protected-source-role-retirement-retry-head"
}

func postgresReplicationProtectedSourceRoleRetirementRetryKey(workID string, prior int64) string {
	return StateKey(
		workID,
	) + "/postgres-replication-protected-source-role-retirement-retry/" + strconv.FormatInt(
		prior,
		10,
	)
}

func (repository *Repository) readProtectedSourceRoleRetirementRetryHistory(
	ctx context.Context,
	ref AttemptRef,
	revision int64,
	scope *InterruptedPostgresReplicationProtectedSourceRoleRetirement,
	at time.Time,
) error {
	headKey := postgresReplicationProtectedSourceRoleRetirementRetryHeadKey(ref.WorkID)
	rows, err := repository.readExact(ctx, revision, headKey)
	if err != nil {
		return err
	}
	defer keyvalue.ClearValues(rows)
	if row := rows[0]; row != nil {
		head, err := decode[storedPostgresReplicationProtectedSourceRoleRetirementRetryHead](
			postgresReplicationProtectedSourceRoleRetirementRetryHeadKind, row, headKey, revision)
		if err != nil || scope.RoleRetirement.Revision <= 0 ||
			head.Predecessor < scope.RoleRetirement.Revision || head.Predecessor >= row.ModRevision {
			return invalidPostgresReplicationProtectedSourceRoleRetirement()
		}
		if err := repository.openProtectedSourceRoleRetirementRetry(ctx, ref, revision, scope, head.Predecessor, row.ModRevision, at); err != nil {
			return err
		}
	}
	scope.Conditions, err = scope.replicationCleanupRecordGuard(scope.Conditions, headKey, rows[0])
	return err
}

func (repository *Repository) openProtectedSourceRoleRetirementRetry(
	ctx context.Context,
	ref AttemptRef,
	revision int64,
	scope *InterruptedPostgresReplicationProtectedSourceRoleRetirement,
	priorRevision, headRevision int64,
	at time.Time,
) error {
	retryKey := postgresReplicationProtectedSourceRoleRetirementRetryKey(ref.WorkID, priorRevision)
	rows, err := repository.readExact(ctx, revision, retryKey)
	if err != nil {
		return err
	}
	defer keyvalue.ClearValues(rows)
	row := rows[0]
	if row == nil || row.Version != 1 || row.ModRevision != headRevision {
		return invalidPostgresReplicationProtectedSourceRoleRetirement()
	}
	saved, err := decode[storedPostgresReplicationProtectedSourceRoleRetirementRetry](
		postgresReplicationProtectedSourceRoleRetirementRetryKind, row, retryKey, revision)
	actor := saved.Binding.Source.Actor
	expected := scope.protectedSourceRoleRetirementBinding(ref, actor)
	if err != nil || saved.Binding != expected || !validBridgeRetirementActor(ref.Executor, scope.Replacement, actor) ||
		saved.Prior.Revision != priorRevision || saved.Prior.Reloaded != scope.Reloaded ||
		saved.Prior.ReloadedRevision != scope.ReloadedRevision || saved.Prior.ReloadedEvidence != scope.ReloadedEvidence ||
		saved.ExecutorRevision <= max(scope.Install.Revision, scope.SourceReceiptRevision) ||
		saved.ExecutorRevision >= saved.ObservationRevision || saved.ExecutorRevision > scope.executorRevision ||
		saved.AdmittedAt.After(at) || actor != scope.Replacement && at.Before(saved.ExpiresAt) {
		return invalidPostgresReplicationProtectedSourceRoleRetirement()
	}
	if err := repository.checkProtectedSourceRoleRetirementRetryPrior(ctx, ref, revision, scope, saved); err != nil {
		return err
	}
	observed, err := repository.readProtectedSourceRoleRetirementRecoveryObservation(ctx, ref, revision, *scope,
		saved.Prior, saved.PriorEvidence, actor, saved.AdmittedAt)
	if err != nil {
		return err
	}
	grant := newProtectedSourceRoleRetirementRetryGrant(
		saved.Prior,
		observed,
		actor,
		row.ModRevision,
		saved.AdmittedAt,
		saved.ExpiresAt,
		true,
	)
	if observed.Revision != saved.ObservationRevision || observed.Evidence != saved.ObservationEvidence ||
		observed.Revision <= priorRevision || grant.Validate(scope.Forward, scope.Receipt, scope.Install, scope.Reload, scope.Replacement) != nil {
		return invalidPostgresReplicationProtectedSourceRoleRetirement()
	}
	scope.Conditions, err = scope.joinReplicationCleanupConditions(scope.Conditions, []keyvalue.Condition{
		{Key: retryKey, ModRevision: row.ModRevision}, observed.Condition,
	})
	if err != nil {
		return err
	}
	scope.RoleRetirement, scope.RoleRetirementEvidence = grant, evidence(row.Value, scope.Cutover.Plan)
	scope.RoleRetryPriorRevision = priorRevision
	scope.RoleRetryPrior, scope.RoleRetryPriorEvidence = saved.Prior, saved.PriorEvidence
	scope.RoleRetryObservation, scope.RoleRetryObservationRevision, scope.RoleRetryObservationEvidence = observed.Observation, observed.Revision, observed.Evidence
	return nil
}

func (repository *Repository) checkProtectedSourceRoleRetirementRetryPrior(
	ctx context.Context,
	ref AttemptRef,
	revision int64,
	scope *InterruptedPostgresReplicationProtectedSourceRoleRetirement,
	saved storedPostgresReplicationProtectedSourceRoleRetirementRetry,
) error {
	if saved.PriorParent == 0 {
		if saved.Prior != scope.RoleRetirement || saved.PriorEvidence != scope.RoleRetirementEvidence {
			return invalidPostgresReplicationProtectedSourceRoleRetirement()
		}
		return nil
	}
	if saved.PriorParent < scope.RoleRetirement.Revision || saved.PriorParent >= saved.Prior.Revision {
		return invalidPostgresReplicationProtectedSourceRoleRetirement()
	}
	key := postgresReplicationProtectedSourceRoleRetirementRetryKey(ref.WorkID, saved.PriorParent)
	rows, err := repository.readExact(ctx, revision, key)
	if err != nil {
		return err
	}
	defer keyvalue.ClearValues(rows)
	row := rows[0]
	prior, err := decode[storedPostgresReplicationProtectedSourceRoleRetirementRetry](
		postgresReplicationProtectedSourceRoleRetirementRetryKind, row, key, revision)
	if err != nil || row.Version != 1 || row.ModRevision != saved.Prior.Revision ||
		evidence(row.Value, scope.Cutover.Plan) != saved.PriorEvidence ||
		prior.Binding.Source.Actor != saved.Prior.Actor || prior.ObservationRevision != saved.Prior.RecoveryRevision ||
		prior.ObservationEvidence != saved.Prior.RecoveryEvidence ||
		!prior.AdmittedAt.Equal(saved.Prior.AdmittedAt) || !prior.ExpiresAt.Equal(saved.Prior.ExpiresAt) {
		return invalidPostgresReplicationProtectedSourceRoleRetirement()
	}
	observed, err := repository.readProtectedSourceRoleRetirementRecoveryObservation(ctx, ref, revision, *scope,
		prior.Prior, prior.PriorEvidence, prior.Binding.Source.Actor, prior.AdmittedAt)
	if err != nil {
		return err
	}
	if observed.Revision != saved.Prior.RecoveryRevision || observed.Evidence != saved.Prior.RecoveryEvidence ||
		observed.Observation != saved.Prior.RecoveryObservation {
		return invalidPostgresReplicationProtectedSourceRoleRetirement()
	}
	scope.Conditions, err = scope.joinReplicationCleanupConditions(scope.Conditions, []keyvalue.Condition{
		{Key: key, ModRevision: row.ModRevision}, observed.Condition,
	})
	return err
}
