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
	postgresReplicationProtectedSourceReloadRetryHeadKind = "backing-change-postgres-replication-protected-source-reload-retry-head"
	postgresReplicationProtectedSourceReloadRetryKind     = "backing-change-postgres-replication-protected-source-reload-retry"
)

type storedPostgresReplicationProtectedSourceReloadRetryHead struct {
	Predecessor int64 `json:"predecessor"`
}

type storedPostgresReplicationProtectedSourceReloadRetry struct {
	Binding             postgresReplicationProtectedSourceRecoveryBinding    `json:"binding"`
	ExecutorRevision    int64                                                `json:"executor_revision"`
	Prior               change.PostgresReplicationProtectedSourceReloadGrant `json:"prior"`
	PriorEvidence       workexecution.Input                                  `json:"prior_evidence"`
	PriorParent         int64                                                `json:"prior_parent"`
	ObservationRevision int64                                                `json:"observation_revision"`
	ObservationEvidence workexecution.Input                                  `json:"observation_evidence"`
	AdmittedAt          time.Time                                            `json:"admitted_at"`
	ExpiresAt           time.Time                                            `json:"expires_at"`
}

func postgresReplicationProtectedSourceReloadRetryHeadKey(workID string) string {
	return StateKey(workID) + "/postgres-replication-protected-source-reload-retry-head"
}

func postgresReplicationProtectedSourceReloadRetryKey(workID string, prior int64) string {
	return StateKey(workID) + "/postgres-replication-protected-source-reload-retry/" + strconv.FormatInt(prior, 10)
}

func (repository *Repository) readProtectedSourceReloadRetryHistory(ctx context.Context, ref AttemptRef, revision int64,
	scope *InterruptedPostgresReplicationProtectedSourceReload, at time.Time,
) error {
	headKey := postgresReplicationProtectedSourceReloadRetryHeadKey(ref.WorkID)
	rows, err := repository.readExact(ctx, revision, headKey)
	if err != nil {
		return err
	}
	defer keyvalue.ClearValues(rows)
	if row := rows[0]; row != nil {
		head, err := decode[storedPostgresReplicationProtectedSourceReloadRetryHead](
			postgresReplicationProtectedSourceReloadRetryHeadKind, row, headKey, revision)
		if err != nil || scope.Reload.Revision <= 0 ||
			head.Predecessor < scope.Reload.Revision || head.Predecessor >= row.ModRevision {
			return invalidPostgresReplicationProtectedSourceReload()
		}
		if err := repository.openProtectedSourceReloadRetry(ctx, ref, revision, scope, head.Predecessor, row.ModRevision, at); err != nil {
			return err
		}
	}
	scope.Conditions, err = scope.replicationCleanupRecordGuard(scope.Conditions, headKey, rows[0])
	return err
}

func (repository *Repository) openProtectedSourceReloadRetry(ctx context.Context, ref AttemptRef, revision int64,
	scope *InterruptedPostgresReplicationProtectedSourceReload, priorRevision, headRevision int64, at time.Time,
) error {
	retryKey := postgresReplicationProtectedSourceReloadRetryKey(ref.WorkID, priorRevision)
	rows, err := repository.readExact(ctx, revision, retryKey)
	if err != nil {
		return err
	}
	defer keyvalue.ClearValues(rows)
	row := rows[0]
	if row == nil || row.Version != 1 || row.ModRevision != headRevision {
		return invalidPostgresReplicationProtectedSourceReload()
	}
	saved, err := decode[storedPostgresReplicationProtectedSourceReloadRetry](
		postgresReplicationProtectedSourceReloadRetryKind, row, retryKey, revision)
	actor := saved.Binding.Actor
	expected := scope.protectedSourceRecoveryBinding(ref)
	expected.Actor = actor
	if err != nil || saved.Binding != expected || !validBridgeRetirementActor(ref.Executor, scope.Replacement, actor) ||
		saved.Prior.Revision != priorRevision || saved.Prior.RetryPredecessorRevision != saved.PriorParent ||
		saved.Prior.FilesRestored != scope.FilesRestored ||
		saved.Prior.FilesRestoredRevision != scope.FilesRestoredRevision || saved.Prior.FilesRestoredEvidence != scope.FilesRestoredEvidence ||
		saved.ExecutorRevision <= max(scope.Install.Revision, scope.SourceReceiptRevision) ||
		saved.ExecutorRevision >= saved.ObservationRevision || saved.ExecutorRevision > scope.executorRevision ||
		saved.AdmittedAt.After(at) || actor != scope.Replacement && at.Before(saved.ExpiresAt) {
		return invalidPostgresReplicationProtectedSourceReload()
	}
	if err := repository.checkProtectedSourceReloadRetryPrior(ctx, ref, revision, scope, saved); err != nil {
		return err
	}
	observed, err := repository.readProtectedSourceReloadRecoveryObservation(ctx, ref, revision, *scope,
		saved.Prior, saved.PriorEvidence, actor, saved.AdmittedAt)
	if err != nil {
		return err
	}
	grant := newProtectedSourceReloadRetryGrant(
		saved.Prior,
		observed,
		actor,
		row.ModRevision,
		saved.AdmittedAt,
		saved.ExpiresAt,
		true,
	)
	if observed.Revision != saved.ObservationRevision || observed.Evidence != saved.ObservationEvidence ||
		observed.Revision <= priorRevision || grant.Validate(scope.Forward, scope.Receipt, scope.Install, scope.Replacement) != nil {
		return invalidPostgresReplicationProtectedSourceReload()
	}
	scope.Conditions, err = scope.joinReplicationCleanupConditions(scope.Conditions, []keyvalue.Condition{
		{Key: retryKey, ModRevision: row.ModRevision}, observed.Condition,
	})
	if err != nil {
		return err
	}
	scope.Reload, scope.ReloadEvidence = grant, evidence(row.Value, scope.Cutover.Plan)
	scope.ReloadRetryPriorRevision = priorRevision
	scope.ReloadRetryPrior, scope.ReloadRetryPriorEvidence = saved.Prior, saved.PriorEvidence
	scope.ReloadRetryObservation = observed.Observation
	return nil
}

func (repository *Repository) checkProtectedSourceReloadRetryPrior(
	ctx context.Context,
	ref AttemptRef,
	revision int64,
	scope *InterruptedPostgresReplicationProtectedSourceReload,
	saved storedPostgresReplicationProtectedSourceReloadRetry,
) error {
	if saved.PriorParent == 0 {
		if saved.Prior != scope.Reload || saved.PriorEvidence != scope.ReloadEvidence {
			return invalidPostgresReplicationProtectedSourceReload()
		}
		return nil
	}
	if saved.PriorParent < scope.Reload.Revision || saved.PriorParent >= saved.Prior.Revision {
		return invalidPostgresReplicationProtectedSourceReload()
	}
	key := postgresReplicationProtectedSourceReloadRetryKey(ref.WorkID, saved.PriorParent)
	rows, err := repository.readExact(ctx, revision, key)
	if err != nil {
		return err
	}
	defer keyvalue.ClearValues(rows)
	row := rows[0]
	prior, err := decode[storedPostgresReplicationProtectedSourceReloadRetry](
		postgresReplicationProtectedSourceReloadRetryKind, row, key, revision)
	if err != nil || row.Version != 1 || row.ModRevision != saved.Prior.Revision ||
		evidence(row.Value, scope.Cutover.Plan) != saved.PriorEvidence ||
		prior.Binding.Actor != saved.Prior.Actor || prior.ObservationRevision != saved.Prior.ObservationRevision ||
		prior.ObservationEvidence != saved.Prior.ObservationEvidence ||
		!prior.AdmittedAt.Equal(saved.Prior.AdmittedAt) || !prior.ExpiresAt.Equal(saved.Prior.ExpiresAt) {
		return invalidPostgresReplicationProtectedSourceReload()
	}
	observed, err := repository.readProtectedSourceReloadRecoveryObservation(ctx, ref, revision, *scope,
		prior.Prior, prior.PriorEvidence, prior.Binding.Actor, prior.AdmittedAt)
	if err != nil {
		return err
	}
	if observed.Revision != saved.Prior.ObservationRevision || observed.Evidence != saved.Prior.ObservationEvidence ||
		observed.Observation.Observation != saved.Prior.Observation {
		return invalidPostgresReplicationProtectedSourceReload()
	}
	scope.Conditions, err = scope.joinReplicationCleanupConditions(scope.Conditions, []keyvalue.Condition{
		{Key: key, ModRevision: row.ModRevision}, observed.Condition,
	})
	return err
}
