package backingchange

import (
	"context"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

// PrepareInterruptedPostgresReplicationProtectedSourceRoleRetirementRetry binds a new
// one-use grant to the post-expiry pre-state proof. The active round and the
// immutable grant are committed together, competing with a verified absence receipt.
func (repository *Repository) PrepareInterruptedPostgresReplicationProtectedSourceRoleRetirementRetry(
	ctx context.Context, ref AttemptRef, revision int64, actor workexecution.Identity,
	priorGrantRevision, observationRevision int64, at time.Time,
) (PreparedInterruptedPostgresReplicationProtectedSourceRoleRetirement, error) {
	var zero PreparedInterruptedPostgresReplicationProtectedSourceRoleRetirement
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
	if priorGrantRevision <= 0 || observationRevision <= priorGrantRevision {
		return zero, invalidPostgresReplicationProtectedSourceRoleRetirement()
	}
	if scope.RoleRetryPriorRevision == priorGrantRevision && scope.RoleRetryObservationRevision == observationRevision {
		return PreparedInterruptedPostgresReplicationProtectedSourceRoleRetirement{
			Change: workqueue.Change{Conditions: scope.Conditions}, Grant: scope.RoleRetirement,
			Evidence: scope.RoleRetirementEvidence, ReplayRevision: scope.RoleRetirement.Revision,
		}, nil
	}
	if priorGrantRevision != scope.RoleRetirement.Revision {
		return zero, invalidPostgresReplicationProtectedSourceRoleRetirement()
	}
	recovery, err := repository.readCurrentProtectedSourceRoleRetirementRecovery(ctx, ref, revision, scope, actor, at)
	if err != nil {
		return zero, err
	}
	if recovery.RecoveryObservationRevision != observationRevision {
		return zero, invalidPostgresReplicationProtectedSourceRoleRetirement()
	}
	key := postgresReplicationProtectedSourceRoleRetirementRetryKey(ref.WorkID, priorGrantRevision)
	guards, err := repository.requirePostgresReplicationProtectedSetupAbsenceWithin(
		ctx,
		revision,
		recovery.replicationCleanupGuardLimit(),
		recovery.Conditions,
		key,
	)
	if err != nil {
		return zero, err
	}
	if len(guards)+2 > recovery.replicationCleanupGuardLimit() {
		return zero, invalidPostgresReplicationProtectedSourceRoleRetirement()
	}
	observed := protectedSourceRoleRetirementRecoveryObservation{
		Observation: recovery.RecoveryObservation, Revision: observationRevision, Evidence: recovery.RecoveryObservationEvidence,
	}
	grant := newProtectedSourceRoleRetirementRetryGrant(scope.RoleRetirement, observed, actor, revision+1,
		at, at.Add(change.PostgresReplicationProtectedSourceRoleRetirementWindow), false)
	if grant.Validate(scope.Forward, scope.Receipt, scope.Install, scope.Reload, actor) != nil {
		return zero, invalidPostgresReplicationProtectedSourceRoleRetirement()
	}
	raw, err := encode(
		postgresReplicationProtectedSourceRoleRetirementRetryKind,
		storedPostgresReplicationProtectedSourceRoleRetirementRetry{
			Binding: scope.protectedSourceRoleRetirementBinding(ref, actor), ExecutorRevision: scope.executorRevision,
			Prior: scope.RoleRetirement, PriorEvidence: scope.RoleRetirementEvidence, PriorParent: scope.RoleRetryPriorRevision,
			ObservationRevision: observationRevision, ObservationEvidence: recovery.RecoveryObservationEvidence,
			AdmittedAt: grant.AdmittedAt, ExpiresAt: grant.ExpiresAt,
		},
	)
	if err != nil {
		return zero, err
	}
	head, err := encode(postgresReplicationProtectedSourceRoleRetirementRetryHeadKind,
		storedPostgresReplicationProtectedSourceRoleRetirementRetryHead{Predecessor: priorGrantRevision})
	if err != nil {
		return zero, err
	}
	grant.Revision = 0
	return PreparedInterruptedPostgresReplicationProtectedSourceRoleRetirement{
		Change: workqueue.Change{
			Conditions: guards,
			Mutations: []keyvalue.Mutation{
				{Type: keyvalue.MutationPut, Key: key, Value: raw},
				{
					Type:  keyvalue.MutationPut,
					Key:   postgresReplicationProtectedSourceRoleRetirementRetryHeadKey(ref.WorkID),
					Value: head,
				},
			},
		},
		Grant: grant, Evidence: evidence(raw, scope.Cutover.Plan),
	}, nil
}

func newProtectedSourceRoleRetirementRetryGrant(grant change.PostgresReplicationProtectedSourceRoleRetirementGrant,
	observed protectedSourceRoleRetirementRecoveryObservation,
	actor workexecution.Identity, revision int64,
	admittedAt, expiresAt time.Time, replay bool,
) change.PostgresReplicationProtectedSourceRoleRetirementGrant {
	grant.RecoveryObservation, grant.RecoveryRevision, grant.RecoveryEvidence = observed.Observation, observed.Revision, observed.Evidence
	grant.Actor, grant.Revision, grant.AdmittedAt, grant.ExpiresAt, grant.Replay = actor, revision, admittedAt, expiresAt, replay
	return grant
}
