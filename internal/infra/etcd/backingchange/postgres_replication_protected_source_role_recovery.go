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

const postgresReplicationProtectedSourceRoleRetirementRecoveryObservationKind = "backing-change-postgres-replication-protected-source-role-retirement-recovery-observation"

type InterruptedPostgresReplicationProtectedSourceRoleRetirementRecovery struct {
	InterruptedPostgresReplicationProtectedSourceRoleRetirement
	RecoveryObservation         change.PostgresReplicationProtectedSourceRoleRetirementRecoveryObservation
	RecoveryObservationRevision int64
	RecoveryObservationEvidence workexecution.Input
}

type PreparedInterruptedPostgresReplicationProtectedSourceRoleRetirementRecoveryObservation struct {
	Change         workqueue.Change
	Observation    change.PostgresReplicationProtectedSourceRoleRetirementRecoveryObservation
	Evidence       workexecution.Input
	ReplayRevision int64
}

type storedPostgresReplicationProtectedSourceRoleRetirementRecoveryObservation struct {
	Binding          postgresReplicationProtectedSourceRoleRetirementBinding                    `json:"binding"`
	ExecutorRevision int64                                                                      `json:"executor_revision"`
	GrantEvidence    workexecution.Input                                                        `json:"grant_evidence"`
	Observation      change.PostgresReplicationProtectedSourceRoleRetirementRecoveryObservation `json:"observation"`
	RecordedAt       time.Time                                                                  `json:"recorded_at"`
}

type protectedSourceRoleRetirementRecoveryObservation struct {
	Observation change.PostgresReplicationProtectedSourceRoleRetirementRecoveryObservation
	Revision    int64
	Evidence    workexecution.Input
	Condition   keyvalue.Condition
}

func postgresReplicationProtectedSourceRoleRetirementRecoveryObservationKey(
	workID string,
	grantRevision int64,
	actor workexecution.Identity,
) string {
	return StateKey(workID) + "/postgres-replication-protected-source-role-retirement-recovery-observation/" +
		strconv.FormatInt(grantRevision, 10) + "/" + actor.AgentID + "/" + strconv.FormatUint(actor.Generation, 10)
}

// ReadInterruptedPostgresReplicationProtectedSourceRoleRetirementRecovery requires
// expiry of the current grant and no verified role absence receipt.
func (repository *Repository) ReadInterruptedPostgresReplicationProtectedSourceRoleRetirementRecovery(
	ctx context.Context, ref AttemptRef, revision int64, actor workexecution.Identity, at time.Time,
) (InterruptedPostgresReplicationProtectedSourceRoleRetirementRecovery, error) {
	var zero InterruptedPostgresReplicationProtectedSourceRoleRetirementRecovery
	scope, err := repository.ReadInterruptedPostgresReplicationProtectedSourceRoleRetirement(
		ctx,
		ref,
		revision,
		actor,
		at,
	)
	if err != nil {
		return zero, err
	}
	return repository.readCurrentProtectedSourceRoleRetirementRecovery(ctx, ref, revision, scope, actor, at)
}

func (repository *Repository) readCurrentProtectedSourceRoleRetirementRecovery(
	ctx context.Context,
	ref AttemptRef,
	revision int64,
	scope InterruptedPostgresReplicationProtectedSourceRoleRetirement,
	actor workexecution.Identity,
	at time.Time,
) (InterruptedPostgresReplicationProtectedSourceRoleRetirementRecovery, error) {
	var zero InterruptedPostgresReplicationProtectedSourceRoleRetirementRecovery
	if scope.RoleRetirement.Revision <= 0 || scope.RoleRetiredRevision > 0 ||
		at.Before(scope.RoleRetirement.ExpiresAt) {
		return zero, invalidPostgresReplicationProtectedSourceRoleRetirement()
	}
	observed, err := repository.readProtectedSourceRoleRetirementRecoveryObservation(
		ctx, ref, revision, scope, scope.RoleRetirement, scope.RoleRetirementEvidence, actor, at)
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
	return InterruptedPostgresReplicationProtectedSourceRoleRetirementRecovery{
		InterruptedPostgresReplicationProtectedSourceRoleRetirement: scope, RecoveryObservation: observed.Observation,
		RecoveryObservationRevision: observed.Revision, RecoveryObservationEvidence: observed.Evidence,
	}, nil
}

func (repository *Repository) PrepareInterruptedPostgresReplicationProtectedSourceRoleRetirementRecoveryObservation(
	ctx context.Context, ref AttemptRef, revision int64, actor workexecution.Identity,
	observed change.PostgresReplicationProtectedSourceRoleRetirementRecoveryObservation, at time.Time,
) (PreparedInterruptedPostgresReplicationProtectedSourceRoleRetirementRecoveryObservation, error) {
	var zero PreparedInterruptedPostgresReplicationProtectedSourceRoleRetirementRecoveryObservation
	role, err := repository.ReadInterruptedPostgresReplicationProtectedSourceRoleRetirement(
		ctx,
		ref,
		revision,
		actor,
		at,
	)
	if err != nil {
		return zero, err
	}
	if role.RoleRetryPriorRevision > 0 && role.RoleRetryPriorRevision == observed.GrantRevision {
		if role.RoleRetirement.Actor != actor || role.RoleRetryObservation != observed {
			return zero, invalidPostgresReplicationProtectedSourceRoleRetirement()
		}
		return PreparedInterruptedPostgresReplicationProtectedSourceRoleRetirementRecoveryObservation{
			Change: workqueue.Change{Conditions: role.Conditions}, Observation: observed,
			Evidence: role.RoleRetryObservationEvidence, ReplayRevision: role.RoleRetryObservationRevision,
		}, nil
	}
	scope, err := repository.readCurrentProtectedSourceRoleRetirementRecovery(ctx, ref, revision, role, actor, at)
	if err != nil {
		return zero, err
	}
	result := PreparedInterruptedPostgresReplicationProtectedSourceRoleRetirementRecoveryObservation{
		Change: workqueue.Change{Conditions: scope.Conditions}, Observation: observed,
	}
	if scope.RecoveryObservationRevision > 0 {
		if scope.RecoveryObservation != observed {
			return zero, invalidPostgresReplicationProtectedSourceRoleRetirement()
		}
		result.Evidence, result.ReplayRevision = scope.RecoveryObservationEvidence, scope.RecoveryObservationRevision
		return result, nil
	}
	if !scope.validProtectedSourceRoleRetirementRecoveryObservation(scope.RoleRetirement, actor, observed, at) ||
		len(scope.Conditions)+1 > scope.replicationCleanupGuardLimit() {
		return zero, invalidPostgresReplicationProtectedSourceRoleRetirement()
	}
	raw, err := encode(postgresReplicationProtectedSourceRoleRetirementRecoveryObservationKind,
		storedPostgresReplicationProtectedSourceRoleRetirementRecoveryObservation{
			Binding: scope.protectedSourceRoleRetirementBinding(ref, actor), ExecutorRevision: scope.executorRevision,
			GrantEvidence: scope.RoleRetirementEvidence, Observation: observed, RecordedAt: at,
		})
	if err != nil {
		return zero, err
	}
	result.Evidence = evidence(raw, scope.Cutover.Plan)
	result.Change.Mutations = []keyvalue.Mutation{{
		Type: keyvalue.MutationPut, Key: postgresReplicationProtectedSourceRoleRetirementRecoveryObservationKey(ref.WorkID, scope.RoleRetirement.Revision, actor), Value: raw,
	}}
	return result, nil
}

func (repository *Repository) readProtectedSourceRoleRetirementRecoveryObservation(
	ctx context.Context,
	ref AttemptRef,
	revision int64,
	scope InterruptedPostgresReplicationProtectedSourceRoleRetirement,
	grant change.PostgresReplicationProtectedSourceRoleRetirementGrant,
	grantEvidence workexecution.Input,
	actor workexecution.Identity,
	at time.Time,
) (protectedSourceRoleRetirementRecoveryObservation, error) {
	var zero protectedSourceRoleRetirementRecoveryObservation
	key := postgresReplicationProtectedSourceRoleRetirementRecoveryObservationKey(ref.WorkID, grant.Revision, actor)
	rows, err := repository.readExact(ctx, revision, key)
	if err != nil {
		return zero, err
	}
	defer keyvalue.ClearValues(rows)
	row := rows[0]
	if row == nil {
		return protectedSourceRoleRetirementRecoveryObservation{Condition: keyvalue.Condition{Key: key}}, nil
	}
	saved, err := decode[storedPostgresReplicationProtectedSourceRoleRetirementRecoveryObservation](
		postgresReplicationProtectedSourceRoleRetirementRecoveryObservationKind, row, key, revision)
	expected := scope.protectedSourceRoleRetirementBinding(ref, actor)
	if err != nil || row.Version != 1 || row.ModRevision <= grant.Revision || saved.Binding != expected ||
		saved.GrantEvidence != grantEvidence || saved.ExecutorRevision <= max(scope.Install.Revision, scope.SourceReceiptRevision) ||
		saved.ExecutorRevision >= row.ModRevision || saved.ExecutorRevision > scope.executorRevision ||
		actor != grant.Actor && saved.ExecutorRevision <= grant.Revision || saved.RecordedAt.After(at) ||
		!scope.validProtectedSourceRoleRetirementRecoveryObservation(
			grant,
			actor,
			saved.Observation,
			saved.RecordedAt,
		) {
		return zero, invalidPostgresReplicationProtectedSourceRoleRetirement()
	}
	return protectedSourceRoleRetirementRecoveryObservation{
		Observation: saved.Observation, Revision: row.ModRevision, Evidence: evidence(row.Value, scope.Cutover.Plan),
		Condition: keyvalue.Condition{Key: key, ModRevision: row.ModRevision},
	}, nil
}

func (scope InterruptedPostgresReplicationProtectedSourceRoleRetirement) validProtectedSourceRoleRetirementRecoveryObservation(
	grant change.PostgresReplicationProtectedSourceRoleRetirementGrant,
	actor workexecution.Identity,
	observed change.PostgresReplicationProtectedSourceRoleRetirementRecoveryObservation,
	at time.Time,
) bool {
	return observed.Validate(scope.Forward, scope.Receipt, scope.Install, scope.Reload, grant, actor) == nil &&
		freshPostgresReplicationStandbyObservation(observed.Observation.ObservedAt, grant.ExpiresAt, at)
}
