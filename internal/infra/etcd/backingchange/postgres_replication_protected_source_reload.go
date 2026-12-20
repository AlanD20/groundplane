package backingchange

import (
	"context"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

const (
	postgresReplicationProtectedSourceReloadKind   = "backing-change-postgres-replication-protected-source-reload"
	postgresReplicationProtectedSourceReloadedKind = "backing-change-postgres-replication-protected-source-reloaded"
)

type InterruptedPostgresReplicationProtectedSourceReload struct {
	InterruptedPostgresReplicationProtectedSourceSQL
	Reload                   change.PostgresReplicationProtectedSourceReloadGrant
	ReloadEvidence           workexecution.Input
	ReloadRetryPriorRevision int64
	ReloadRetryPrior         change.PostgresReplicationProtectedSourceReloadGrant
	ReloadRetryPriorEvidence workexecution.Input
	ReloadRetryObservation   change.PostgresReplicationProtectedSourceReloadRecoveryObservation
	Reloaded                 change.PostgresReplicationProtectedSourceReloaded
	ReloadedRevision         int64
	ReloadedEvidence         workexecution.Input
	ReloadedRecordedAt       time.Time
}

type PreparedInterruptedPostgresReplicationProtectedSourceReload struct {
	Change         workqueue.Change
	Grant          change.PostgresReplicationProtectedSourceReloadGrant
	Evidence       workexecution.Input
	ReplayRevision int64
}

type PreparedInterruptedPostgresReplicationProtectedSourceReloaded struct {
	Change         workqueue.Change
	Reloaded       change.PostgresReplicationProtectedSourceReloaded
	Evidence       workexecution.Input
	ReplayRevision int64
}

type storedPostgresReplicationProtectedSourceReload struct {
	Binding             postgresReplicationProtectedSourceRecoveryBinding `json:"binding"`
	ExecutorRevision    int64                                             `json:"executor_revision"`
	ObservationRevision int64                                             `json:"observation_revision"`
	ObservationEvidence workexecution.Input                               `json:"observation_evidence"`
	AdmittedAt          time.Time                                         `json:"admitted_at"`
	ExpiresAt           time.Time                                         `json:"expires_at"`
}

type storedPostgresReplicationProtectedSourceReloaded struct {
	Binding          postgresReplicationProtectedSourceRecoveryBinding `json:"binding"`
	ExecutorRevision int64                                             `json:"executor_revision"`
	GrantEvidence    workexecution.Input                               `json:"grant_evidence"`
	Reloaded         change.PostgresReplicationProtectedSourceReloaded `json:"reloaded"`
	RecordedAt       time.Time                                         `json:"recorded_at"`
}

func postgresReplicationProtectedSourceReloadKey(workID string) string {
	return StateKey(workID) + "/postgres-replication-protected-source-reload"
}

func postgresReplicationProtectedSourceReloadedKey(workID string) string {
	return StateKey(workID) + "/postgres-replication-protected-source-reloaded"
}

// ReadInterruptedPostgresReplicationProtectedSourceReload preserves the
// original reload authorization when a newer executor recovers its result.
func (repository *Repository) ReadInterruptedPostgresReplicationProtectedSourceReload(
	ctx context.Context, ref AttemptRef, revision int64, actor workexecution.Identity, at time.Time,
) (InterruptedPostgresReplicationProtectedSourceReload, error) {
	var zero InterruptedPostgresReplicationProtectedSourceReload
	sql, err := repository.ReadInterruptedPostgresReplicationProtectedSourceSQL(ctx, ref, revision, actor, at)
	if err != nil {
		return zero, err
	}
	return repository.readProtectedSourceReloadFromSQL(ctx, ref, revision, sql, at)
}

func (repository *Repository) readProtectedSourceReloadFromSQL(ctx context.Context, ref AttemptRef, revision int64,
	sql InterruptedPostgresReplicationProtectedSourceSQL, at time.Time,
) (InterruptedPostgresReplicationProtectedSourceReload, error) {
	var zero InterruptedPostgresReplicationProtectedSourceReload
	scope := InterruptedPostgresReplicationProtectedSourceReload{InterruptedPostgresReplicationProtectedSourceSQL: sql}
	grantKey, receiptKey := postgresReplicationProtectedSourceReloadKey(
		ref.WorkID,
	), postgresReplicationProtectedSourceReloadedKey(
		ref.WorkID,
	)
	rows, err := repository.readExact(ctx, revision, grantKey, receiptKey)
	if err != nil {
		return zero, err
	}
	defer keyvalue.ClearValues(rows)
	if rows[0] != nil {
		if err := repository.openProtectedSourceReload(ctx, ref, revision, &scope, grantKey, rows[0], at); err != nil {
			return zero, err
		}
	} else if sql.SQLObservationRevision == 0 || rows[1] != nil {
		return zero, invalidPostgresReplicationProtectedSourceReload()
	}
	if err := repository.readProtectedSourceReloadRetryHistory(ctx, ref, revision, &scope, at); err != nil {
		return zero, err
	}
	if rows[1] != nil {
		if err := scope.openProtectedSourceReloaded(ref, revision, receiptKey, rows[1], at); err != nil {
			return zero, err
		}
	}
	scope.Conditions, err = scope.replicationCleanupRecordGuard(scope.Conditions, grantKey, rows[0])
	if err == nil {
		scope.Conditions, err = scope.replicationCleanupRecordGuard(scope.Conditions, receiptKey, rows[1])
	}
	return scope, err
}

func (repository *Repository) PrepareInterruptedPostgresReplicationProtectedSourceReload(
	ctx context.Context, ref AttemptRef, revision int64, actor workexecution.Identity,
	observationRevision int64, at time.Time,
) (PreparedInterruptedPostgresReplicationProtectedSourceReload, error) {
	var zero PreparedInterruptedPostgresReplicationProtectedSourceReload
	scope, err := repository.ReadInterruptedPostgresReplicationProtectedSourceReload(ctx, ref, revision, actor, at)
	if err != nil {
		return zero, err
	}
	result := PreparedInterruptedPostgresReplicationProtectedSourceReload{
		Change: workqueue.Change{Conditions: scope.Conditions},
	}
	if scope.Reload.Revision > 0 {
		if observationRevision != scope.Reload.ObservationRevision {
			return zero, invalidPostgresReplicationProtectedSourceReload()
		}
		result.Grant, result.Evidence, result.ReplayRevision = scope.Reload, scope.ReloadEvidence, scope.Reload.Revision
		return result, nil
	}
	if observationRevision != scope.SQLObservationRevision || at.Before(scope.SQLObservationRecordedAt) ||
		len(scope.Conditions)+1 > scope.replicationCleanupGuardLimit() {
		return zero, invalidPostgresReplicationProtectedSourceReload()
	}
	grant := scope.protectedSourceReloadGrant(scope.InterruptedPostgresReplicationProtectedSourceSQL, actor, revision+1,
		at, at.Add(change.PostgresReplicationProtectedSourceReloadWindow), false)
	if grant.Validate(scope.Forward, scope.Receipt, scope.Install, actor) != nil {
		return zero, invalidPostgresReplicationProtectedSourceReload()
	}
	raw, err := encode(postgresReplicationProtectedSourceReloadKind, storedPostgresReplicationProtectedSourceReload{
		Binding: scope.protectedSourceRecoveryBinding(ref), ExecutorRevision: scope.executorRevision,
		ObservationRevision: observationRevision, ObservationEvidence: scope.SQLObservationEvidence,
		AdmittedAt: grant.AdmittedAt, ExpiresAt: grant.ExpiresAt,
	})
	if err != nil {
		return zero, err
	}
	grant.Revision = 0
	result.Grant, result.Evidence = grant, evidence(raw, scope.Cutover.Plan)
	result.Change.Mutations = []keyvalue.Mutation{{
		Type: keyvalue.MutationPut, Key: postgresReplicationProtectedSourceReloadKey(ref.WorkID), Value: raw,
	}}
	return result, nil
}

// PrepareInterruptedPostgresReplicationProtectedSourceReloaded records the
// loaded baseline. Work, the source role and TLS custody remain owned.
func (repository *Repository) PrepareInterruptedPostgresReplicationProtectedSourceReloaded(
	ctx context.Context, ref AttemptRef, revision int64, actor workexecution.Identity,
	reloaded change.PostgresReplicationProtectedSourceReloaded, at time.Time,
) (PreparedInterruptedPostgresReplicationProtectedSourceReloaded, error) {
	var zero PreparedInterruptedPostgresReplicationProtectedSourceReloaded
	scope, err := repository.ReadInterruptedPostgresReplicationProtectedSourceReload(ctx, ref, revision, actor, at)
	if err != nil {
		return zero, err
	}
	result := PreparedInterruptedPostgresReplicationProtectedSourceReloaded{
		Change: workqueue.Change{Conditions: scope.Conditions}, Reloaded: reloaded,
	}
	if scope.ReloadedRevision > 0 {
		if scope.Reloaded != reloaded {
			return zero, invalidPostgresReplicationProtectedSourceReload()
		}
		result.Evidence, result.ReplayRevision = scope.ReloadedEvidence, scope.ReloadedRevision
		return result, nil
	}
	if !scope.validProtectedSourceReloaded(reloaded, actor, at) ||
		len(scope.Conditions)+1 > scope.replicationCleanupGuardLimit() {
		return zero, invalidPostgresReplicationProtectedSourceReload()
	}
	raw, err := encode(postgresReplicationProtectedSourceReloadedKind, storedPostgresReplicationProtectedSourceReloaded{
		Binding: scope.protectedSourceRecoveryBinding(ref), ExecutorRevision: scope.executorRevision,
		GrantEvidence: scope.ReloadEvidence, Reloaded: reloaded, RecordedAt: at,
	})
	if err != nil {
		return zero, err
	}
	result.Evidence = evidence(raw, scope.Cutover.Plan)
	result.Change.Mutations = []keyvalue.Mutation{{
		Type: keyvalue.MutationPut, Key: postgresReplicationProtectedSourceReloadedKey(ref.WorkID), Value: raw,
	}}
	return result, nil
}

func (repository *Repository) openProtectedSourceReload(ctx context.Context, ref AttemptRef, revision int64,
	scope *InterruptedPostgresReplicationProtectedSourceReload, key string, row *keyvalue.KeyValue, at time.Time,
) error {
	saved, err := decode[storedPostgresReplicationProtectedSourceReload](
		postgresReplicationProtectedSourceReloadKind,
		row,
		key,
		revision,
	)
	expected := scope.protectedSourceRecoveryBinding(ref)
	actor := saved.Binding.Actor
	expected.Actor = actor
	if err != nil || row.Version != 1 || saved.Binding != expected ||
		!validBridgeRetirementActor(ref.Executor, scope.Replacement, actor) ||
		saved.ExecutorRevision <= max(scope.Install.Revision, scope.SourceReceiptRevision) ||
		saved.ExecutorRevision >= saved.ObservationRevision || saved.ExecutorRevision > scope.executorRevision ||
		saved.AdmittedAt.After(at) || actor != scope.Replacement && at.Before(saved.ExpiresAt) {
		return invalidPostgresReplicationProtectedSourceReload()
	}
	sql := scope.InterruptedPostgresReplicationProtectedSourceSQL
	if actor != scope.Replacement {
		sql.Replacement = actor
		sql.SQLObservationRevision = 0
		if err := repository.readInterruptedPostgresReplicationProtectedSourceSQLObservation(ctx, ref, revision, &sql, at); err != nil {
			return err
		}
		scope.Conditions = sql.Conditions
	}
	grant := scope.protectedSourceReloadGrant(sql, actor, row.ModRevision, saved.AdmittedAt, saved.ExpiresAt, true)
	if grant.ObservationRevision != saved.ObservationRevision ||
		grant.ObservationEvidence != saved.ObservationEvidence ||
		saved.AdmittedAt.Before(sql.SQLObservationRecordedAt) ||
		grant.Validate(scope.Forward, scope.Receipt, scope.Install, scope.Replacement) != nil {
		return invalidPostgresReplicationProtectedSourceReload()
	}
	scope.Reload, scope.ReloadEvidence = grant, evidence(row.Value, scope.Cutover.Plan)
	return nil
}

func (scope InterruptedPostgresReplicationProtectedSourceReload) protectedSourceReloadGrant(
	sql InterruptedPostgresReplicationProtectedSourceSQL, actor workexecution.Identity, revision int64,
	admittedAt, expiresAt time.Time, replay bool,
) change.PostgresReplicationProtectedSourceReloadGrant {
	return change.PostgresReplicationProtectedSourceReloadGrant{
		FilesRestored: scope.FilesRestored, FilesRestoredRevision: scope.FilesRestoredRevision, FilesRestoredEvidence: scope.FilesRestoredEvidence,
		Observation: sql.SQLObservation, ObservationRevision: sql.SQLObservationRevision, ObservationEvidence: sql.SQLObservationEvidence,
		Actor: actor, Revision: revision, AdmittedAt: admittedAt, ExpiresAt: expiresAt, Replay: replay,
	}
}

func (scope *InterruptedPostgresReplicationProtectedSourceReload) openProtectedSourceReloaded(
	ref AttemptRef, revision int64, key string, row *keyvalue.KeyValue, at time.Time,
) error {
	saved, err := decode[storedPostgresReplicationProtectedSourceReloaded](
		postgresReplicationProtectedSourceReloadedKind,
		row,
		key,
		revision,
	)
	actor := saved.Reloaded.Actor
	expected := scope.protectedSourceRecoveryBinding(ref)
	expected.Actor = actor
	if err != nil || row.Version != 1 || row.ModRevision <= scope.Reload.Revision || saved.Binding != expected ||
		saved.GrantEvidence != scope.ReloadEvidence || !validBridgeRetirementActor(ref.Executor, scope.Replacement, actor) ||
		saved.ExecutorRevision <= max(scope.Install.Revision, scope.SourceReceiptRevision) ||
		saved.ExecutorRevision >= row.ModRevision || saved.ExecutorRevision > scope.executorRevision ||
		actor != scope.Reload.Actor && saved.ExecutorRevision <= scope.Reload.Revision || saved.RecordedAt.After(at) ||
		!scope.validProtectedSourceReloaded(saved.Reloaded, actor, saved.RecordedAt) {
		return invalidPostgresReplicationProtectedSourceReload()
	}
	scope.Reloaded, scope.ReloadedRevision, scope.ReloadedRecordedAt = saved.Reloaded, row.ModRevision, saved.RecordedAt
	scope.ReloadedEvidence = evidence(row.Value, scope.Cutover.Plan)
	return nil
}

func (scope InterruptedPostgresReplicationProtectedSourceReload) validProtectedSourceReloaded(
	reloaded change.PostgresReplicationProtectedSourceReloaded, actor workexecution.Identity, at time.Time,
) bool {
	return scope.Reload.Revision > 0 &&
		reloaded.Validate(scope.Forward, scope.Receipt, scope.Install, scope.Reload, actor) == nil &&
		freshPostgresReplicationStandbyObservation(reloaded.Observation.ObservedAt, scope.Reload.AdmittedAt, at)
}

func invalidPostgresReplicationProtectedSourceReload() error {
	return conflict("PostgreSQL source recovery reload requires exact restored files and a verified SQL observation")
}
