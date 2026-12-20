package backingchange

import (
	"context"
	"strconv"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

const postgresReplicationProtectedSourceReloadRecoveryObservationKind = "backing-change-postgres-replication-protected-source-reload-recovery-observation"

type InterruptedPostgresReplicationProtectedSourceReloadRecovery struct {
	InterruptedPostgresReplicationProtectedSourceReload
	RecoveryObservation         change.PostgresReplicationProtectedSourceReloadRecoveryObservation
	RecoveryObservationRevision int64
	RecoveryObservationEvidence workexecution.Input
}

type PreparedInterruptedPostgresReplicationProtectedSourceReloadRecoveryObservation struct {
	Change         workqueue.Change
	Observation    change.PostgresReplicationProtectedSourceReloadRecoveryObservation
	Evidence       workexecution.Input
	ReplayRevision int64
}

type storedPostgresReplicationProtectedSourceReloadRecoveryObservation struct {
	Binding          postgresReplicationProtectedSourceRecoveryBinding                  `json:"binding"`
	ExecutorRevision int64                                                              `json:"executor_revision"`
	GrantEvidence    workexecution.Input                                                `json:"grant_evidence"`
	Observation      change.PostgresReplicationProtectedSourceReloadRecoveryObservation `json:"observation"`
	RecordedAt       time.Time                                                          `json:"recorded_at"`
}

type protectedSourceReloadRecoveryObservation struct {
	Observation change.PostgresReplicationProtectedSourceReloadRecoveryObservation
	Revision    int64
	Evidence    workexecution.Input
	Condition   keyvalue.Condition
}

func postgresReplicationProtectedSourceReloadRecoveryObservationKey(
	workID string,
	grantRevision int64,
	actor workexecution.Identity,
) string {
	return StateKey(workID) + "/postgres-replication-protected-source-reload-recovery-observation/" +
		strconv.FormatInt(grantRevision, 10) + "/" + actor.AgentID + "/" + strconv.FormatUint(actor.Generation, 10)
}

// ReadInterruptedPostgresReplicationProtectedSourceReloadRecovery requires
// expiry of the current grant and no successful loaded-state receipt.
func (repository *Repository) ReadInterruptedPostgresReplicationProtectedSourceReloadRecovery(
	ctx context.Context, ref AttemptRef, revision int64, actor workexecution.Identity, at time.Time,
) (InterruptedPostgresReplicationProtectedSourceReloadRecovery, error) {
	var zero InterruptedPostgresReplicationProtectedSourceReloadRecovery
	scope, err := repository.ReadInterruptedPostgresReplicationProtectedSourceReload(ctx, ref, revision, actor, at)
	if err != nil {
		return zero, err
	}
	return repository.readCurrentProtectedSourceReloadRecovery(ctx, ref, revision, scope, actor, at)
}

func (repository *Repository) readCurrentProtectedSourceReloadRecovery(
	ctx context.Context,
	ref AttemptRef,
	revision int64,
	scope InterruptedPostgresReplicationProtectedSourceReload,
	actor workexecution.Identity,
	at time.Time,
) (InterruptedPostgresReplicationProtectedSourceReloadRecovery, error) {
	var zero InterruptedPostgresReplicationProtectedSourceReloadRecovery
	if scope.Reload.Revision <= 0 || scope.ReloadedRevision > 0 || at.Before(scope.Reload.ExpiresAt) {
		return zero, invalidPostgresReplicationProtectedSourceReload()
	}
	observed, err := repository.readProtectedSourceReloadRecoveryObservation(
		ctx, ref, revision, scope, scope.Reload, scope.ReloadEvidence, actor, at)
	if err != nil {
		return zero, err
	}
	scope.Conditions, err = scope.joinReplicationCleanupConditions(
		scope.Conditions,
		[]keyvalue.Condition{observed.Condition},
	)
	if err != nil {
		return zero, err
	}
	return InterruptedPostgresReplicationProtectedSourceReloadRecovery{
		InterruptedPostgresReplicationProtectedSourceReload: scope, RecoveryObservation: observed.Observation,
		RecoveryObservationRevision: observed.Revision, RecoveryObservationEvidence: observed.Evidence,
	}, nil
}

func (repository *Repository) PrepareInterruptedPostgresReplicationProtectedSourceReloadRecoveryObservation(
	ctx context.Context, ref AttemptRef, revision int64, actor workexecution.Identity,
	observed change.PostgresReplicationProtectedSourceReloadRecoveryObservation, at time.Time,
) (PreparedInterruptedPostgresReplicationProtectedSourceReloadRecoveryObservation, error) {
	var zero PreparedInterruptedPostgresReplicationProtectedSourceReloadRecoveryObservation
	scope, err := repository.ReadInterruptedPostgresReplicationProtectedSourceReloadRecovery(
		ctx,
		ref,
		revision,
		actor,
		at,
	)
	if err != nil {
		return zero, err
	}
	result := PreparedInterruptedPostgresReplicationProtectedSourceReloadRecoveryObservation{
		Change: workqueue.Change{Conditions: scope.Conditions}, Observation: observed,
	}
	if scope.RecoveryObservationRevision > 0 {
		if scope.RecoveryObservation != observed {
			return zero, invalidPostgresReplicationProtectedSourceReload()
		}
		result.Evidence, result.ReplayRevision = scope.RecoveryObservationEvidence, scope.RecoveryObservationRevision
		return result, nil
	}
	if !scope.validProtectedSourceReloadRecoveryObservation(scope.Reload, actor, observed, at) ||
		len(scope.Conditions)+1 > scope.replicationCleanupGuardLimit() {
		return zero, invalidPostgresReplicationProtectedSourceReload()
	}
	raw, err := encode(postgresReplicationProtectedSourceReloadRecoveryObservationKind,
		storedPostgresReplicationProtectedSourceReloadRecoveryObservation{
			Binding: scope.protectedSourceRecoveryBinding(ref), ExecutorRevision: scope.executorRevision,
			GrantEvidence: scope.ReloadEvidence, Observation: observed, RecordedAt: at,
		})
	if err != nil {
		return zero, err
	}
	result.Evidence = evidence(raw, scope.Cutover.Plan)
	result.Change.Mutations = []keyvalue.Mutation{{
		Type: keyvalue.MutationPut, Key: postgresReplicationProtectedSourceReloadRecoveryObservationKey(ref.WorkID, scope.Reload.Revision, actor), Value: raw,
	}}
	return result, nil
}

func (repository *Repository) readProtectedSourceReloadRecoveryObservation(
	ctx context.Context,
	ref AttemptRef,
	revision int64,
	scope InterruptedPostgresReplicationProtectedSourceReload,
	grant change.PostgresReplicationProtectedSourceReloadGrant,
	grantEvidence workexecution.Input,
	actor workexecution.Identity,
	at time.Time,
) (protectedSourceReloadRecoveryObservation, error) {
	var zero protectedSourceReloadRecoveryObservation
	key := postgresReplicationProtectedSourceReloadRecoveryObservationKey(ref.WorkID, grant.Revision, actor)
	rows, err := repository.readExact(ctx, revision, key)
	if err != nil {
		return zero, err
	}
	defer keyvalue.ClearValues(rows)
	row := rows[0]
	if row == nil {
		return protectedSourceReloadRecoveryObservation{Condition: keyvalue.Condition{Key: key}}, nil
	}
	saved, err := decode[storedPostgresReplicationProtectedSourceReloadRecoveryObservation](
		postgresReplicationProtectedSourceReloadRecoveryObservationKind, row, key, revision)
	expected := scope.protectedSourceRecoveryBinding(ref)
	expected.Actor = actor
	if err != nil || row.Version != 1 || row.ModRevision <= grant.Revision || saved.Binding != expected ||
		saved.GrantEvidence != grantEvidence || saved.ExecutorRevision <= max(scope.Install.Revision, scope.SourceReceiptRevision) ||
		saved.ExecutorRevision >= row.ModRevision || saved.ExecutorRevision > scope.executorRevision ||
		actor != grant.Actor && saved.ExecutorRevision <= grant.Revision || saved.RecordedAt.After(at) ||
		!scope.validProtectedSourceReloadRecoveryObservation(grant, actor, saved.Observation, saved.RecordedAt) {
		return zero, invalidPostgresReplicationProtectedSourceReload()
	}
	return protectedSourceReloadRecoveryObservation{
		Observation: saved.Observation, Revision: row.ModRevision, Evidence: evidence(row.Value, scope.Cutover.Plan),
		Condition: keyvalue.Condition{Key: key, ModRevision: row.ModRevision},
	}, nil
}

func (scope InterruptedPostgresReplicationProtectedSourceReload) validProtectedSourceReloadRecoveryObservation(
	grant change.PostgresReplicationProtectedSourceReloadGrant, actor workexecution.Identity,
	observed change.PostgresReplicationProtectedSourceReloadRecoveryObservation, at time.Time,
) bool {
	return observed.Validate(scope.Forward, scope.Receipt, scope.Install, grant, actor) == nil &&
		freshPostgresReplicationStandbyObservation(observed.Observation.ObservedAt, grant.ExpiresAt, at)
}
