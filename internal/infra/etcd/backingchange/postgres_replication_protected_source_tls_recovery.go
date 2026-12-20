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

const postgresReplicationProtectedSourceTLSRetirementRecoveryObservationKind = "backing-change-postgres-replication-protected-source-tls-retirement-recovery-observation"

type InterruptedPostgresReplicationProtectedSourceTLSRetirementRecovery struct {
	InterruptedPostgresReplicationProtectedSourceTLSRetirement
	RecoveryObservation         change.PostgresReplicationProtectedSourceTLSRetirementRetryObservation
	RecoveryObservationRevision int64
	RecoveryObservationEvidence workexecution.Input
}

type PreparedInterruptedPostgresReplicationProtectedSourceTLSRetirementRecoveryObservation struct {
	Change         workqueue.Change
	Observation    change.PostgresReplicationProtectedSourceTLSRetirementRetryObservation
	Evidence       workexecution.Input
	ReplayRevision int64
}

type storedPostgresReplicationProtectedSourceTLSRetirementRecoveryObservation struct {
	Binding          postgresReplicationProtectedSourceTLSRetirementBinding                 `json:"binding"`
	ExecutorRevision int64                                                                  `json:"executor_revision"`
	GrantEvidence    workexecution.Input                                                    `json:"grant_evidence"`
	Observation      change.PostgresReplicationProtectedSourceTLSRetirementRetryObservation `json:"observation"`
	RecordedAt       time.Time                                                              `json:"recorded_at"`
}

type protectedSourceTLSRetirementRecoveryObservation struct {
	Observation change.PostgresReplicationProtectedSourceTLSRetirementRetryObservation
	Revision    int64
	Evidence    workexecution.Input
	Condition   keyvalue.Condition
}

func postgresReplicationProtectedSourceTLSRetirementRecoveryObservationKey(
	workID string,
	grantRevision int64,
	actor workexecution.Identity,
) string {
	return StateKey(workID) + "/postgres-replication-protected-source-tls-retirement-recovery-observation/" +
		strconv.FormatInt(grantRevision, 10) + "/" + actor.AgentID + "/" + strconv.FormatUint(actor.Generation, 10)
}

// ReadInterruptedPostgresReplicationProtectedSourceTLSRetirementRecovery requires
// expiry of the current grant and no verified journal absence receipt.
func (repository *Repository) ReadInterruptedPostgresReplicationProtectedSourceTLSRetirementRecovery(
	ctx context.Context, ref AttemptRef, revision int64, actor workexecution.Identity, at time.Time,
) (InterruptedPostgresReplicationProtectedSourceTLSRetirementRecovery, error) {
	var zero InterruptedPostgresReplicationProtectedSourceTLSRetirementRecovery
	scope, err := repository.ReadInterruptedPostgresReplicationProtectedSourceTLSRetirement(
		ctx,
		ref,
		revision,
		actor,
		at,
	)
	if err != nil {
		return zero, err
	}
	return repository.readCurrentProtectedSourceTLSRetirementRecovery(ctx, ref, revision, scope, actor, at)
}

func (repository *Repository) readCurrentProtectedSourceTLSRetirementRecovery(
	ctx context.Context,
	ref AttemptRef,
	revision int64,
	scope InterruptedPostgresReplicationProtectedSourceTLSRetirement,
	actor workexecution.Identity,
	at time.Time,
) (InterruptedPostgresReplicationProtectedSourceTLSRetirementRecovery, error) {
	var zero InterruptedPostgresReplicationProtectedSourceTLSRetirementRecovery
	if scope.TLSRetirement.Revision <= 0 || scope.TLSRetiredRevision > 0 ||
		at.Before(scope.TLSRetirement.ExpiresAt) {
		return zero, invalidPostgresReplicationProtectedSourceTLSRetirement()
	}
	observed, err := repository.readProtectedSourceTLSRetirementRecoveryObservation(
		ctx, ref, revision, scope, scope.TLSRetirement, scope.TLSRetirementEvidence, actor, at)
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
	return InterruptedPostgresReplicationProtectedSourceTLSRetirementRecovery{
		InterruptedPostgresReplicationProtectedSourceTLSRetirement: scope, RecoveryObservation: observed.Observation,
		RecoveryObservationRevision: observed.Revision, RecoveryObservationEvidence: observed.Evidence,
	}, nil
}

func (repository *Repository) PrepareInterruptedPostgresReplicationProtectedSourceTLSRetirementRecoveryObservation(
	ctx context.Context, ref AttemptRef, revision int64, actor workexecution.Identity,
	observed change.PostgresReplicationProtectedSourceTLSRetirementRetryObservation, at time.Time,
) (PreparedInterruptedPostgresReplicationProtectedSourceTLSRetirementRecoveryObservation, error) {
	var zero PreparedInterruptedPostgresReplicationProtectedSourceTLSRetirementRecoveryObservation
	tls, err := repository.ReadInterruptedPostgresReplicationProtectedSourceTLSRetirement(
		ctx,
		ref,
		revision,
		actor,
		at,
	)
	if err != nil {
		return zero, err
	}
	if tls.TLSRetryPriorRevision > 0 && tls.TLSRetryPriorRevision == observed.PreviousGrantRevision {
		if tls.TLSRetirement.Actor != actor || tls.TLSRetryObservation != observed {
			return zero, invalidPostgresReplicationProtectedSourceTLSRetirement()
		}
		return PreparedInterruptedPostgresReplicationProtectedSourceTLSRetirementRecoveryObservation{
			Change: workqueue.Change{Conditions: tls.Conditions}, Observation: observed,
			Evidence: tls.TLSRetryObservationEvidence, ReplayRevision: tls.TLSRetryObservationRevision,
		}, nil
	}
	scope, err := repository.readCurrentProtectedSourceTLSRetirementRecovery(ctx, ref, revision, tls, actor, at)
	if err != nil {
		return zero, err
	}
	result := PreparedInterruptedPostgresReplicationProtectedSourceTLSRetirementRecoveryObservation{
		Change: workqueue.Change{Conditions: scope.Conditions}, Observation: observed,
	}
	if scope.RecoveryObservationRevision > 0 {
		if scope.RecoveryObservation != observed {
			return zero, invalidPostgresReplicationProtectedSourceTLSRetirement()
		}
		result.Evidence, result.ReplayRevision = scope.RecoveryObservationEvidence, scope.RecoveryObservationRevision
		return result, nil
	}
	if !scope.validProtectedSourceTLSRetirementRecoveryObservation(scope.TLSRetirement, actor, observed, at) ||
		len(scope.Conditions)+1 > scope.replicationCleanupGuardLimit() {
		return zero, invalidPostgresReplicationProtectedSourceTLSRetirement()
	}
	raw, err := encode(postgresReplicationProtectedSourceTLSRetirementRecoveryObservationKind,
		storedPostgresReplicationProtectedSourceTLSRetirementRecoveryObservation{
			Binding: scope.protectedSourceTLSRetirementBinding(ref, actor), ExecutorRevision: scope.executorRevision,
			GrantEvidence: scope.TLSRetirementEvidence, Observation: observed, RecordedAt: at,
		})
	if err != nil {
		return zero, err
	}
	result.Evidence = evidence(raw, scope.Cutover.Plan)
	result.Change.Mutations = []keyvalue.Mutation{{
		Type: keyvalue.MutationPut, Key: postgresReplicationProtectedSourceTLSRetirementRecoveryObservationKey(ref.WorkID, scope.TLSRetirement.Revision, actor), Value: raw,
	}}
	return result, nil
}

func (repository *Repository) readProtectedSourceTLSRetirementRecoveryObservation(
	ctx context.Context,
	ref AttemptRef,
	revision int64,
	scope InterruptedPostgresReplicationProtectedSourceTLSRetirement,
	grant change.PostgresReplicationProtectedSourceTLSRetirementGrant,
	grantEvidence workexecution.Input,
	actor workexecution.Identity,
	at time.Time,
) (protectedSourceTLSRetirementRecoveryObservation, error) {
	var zero protectedSourceTLSRetirementRecoveryObservation
	key := postgresReplicationProtectedSourceTLSRetirementRecoveryObservationKey(ref.WorkID, grant.Revision, actor)
	rows, err := repository.readExact(ctx, revision, key)
	if err != nil {
		return zero, err
	}
	defer keyvalue.ClearValues(rows)
	row := rows[0]
	if row == nil {
		return protectedSourceTLSRetirementRecoveryObservation{Condition: keyvalue.Condition{Key: key}}, nil
	}
	saved, err := decode[storedPostgresReplicationProtectedSourceTLSRetirementRecoveryObservation](
		postgresReplicationProtectedSourceTLSRetirementRecoveryObservationKind, row, key, revision)
	expected := scope.protectedSourceTLSRetirementBinding(ref, actor)
	if err != nil || row.Version != 1 || row.ModRevision <= grant.Revision || saved.Binding != expected ||
		saved.GrantEvidence != grantEvidence || saved.ExecutorRevision <= max(scope.Install.Revision, scope.SourceReceiptRevision) ||
		saved.ExecutorRevision >= row.ModRevision || saved.ExecutorRevision > scope.executorRevision ||
		actor != grant.Actor && saved.ExecutorRevision <= grant.Revision || saved.RecordedAt.After(at) ||
		!scope.validProtectedSourceTLSRetirementRecoveryObservation(
			grant,
			actor,
			saved.Observation,
			saved.RecordedAt,
		) {
		return zero, invalidPostgresReplicationProtectedSourceTLSRetirement()
	}
	return protectedSourceTLSRetirementRecoveryObservation{
		Observation: saved.Observation, Revision: row.ModRevision, Evidence: evidence(row.Value, scope.Cutover.Plan),
		Condition: keyvalue.Condition{Key: key, ModRevision: row.ModRevision},
	}, nil
}

func (scope InterruptedPostgresReplicationProtectedSourceTLSRetirement) validProtectedSourceTLSRetirementRecoveryObservation(
	grant change.PostgresReplicationProtectedSourceTLSRetirementGrant,
	actor workexecution.Identity,
	observed change.PostgresReplicationProtectedSourceTLSRetirementRetryObservation,
	at time.Time,
) bool {
	return observed.Validate(
		scope.Forward,
		scope.Receipt,
		scope.Install,
		scope.Reload,
		scope.RoleRetirement,
		grant,
		actor,
	) == nil &&
		freshPostgresReplicationStandbyObservation(observed.Observation.ObservedAt, grant.ExpiresAt, at)
}
