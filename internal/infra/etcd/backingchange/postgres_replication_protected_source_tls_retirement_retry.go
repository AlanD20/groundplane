package backingchange

import (
	"context"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

// PrepareInterruptedPostgresReplicationProtectedSourceTLSRetirementRetry binds a new
// one-use grant to the post-expiry pre-state proof. The active round and the
// immutable grant are committed together, competing with a verified absence receipt.
func (repository *Repository) PrepareInterruptedPostgresReplicationProtectedSourceTLSRetirementRetry(
	ctx context.Context, ref AttemptRef, revision int64, actor workexecution.Identity,
	priorGrantRevision, observationRevision int64, at time.Time,
) (PreparedInterruptedPostgresReplicationProtectedSourceTLSRetirement, error) {
	var zero PreparedInterruptedPostgresReplicationProtectedSourceTLSRetirement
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
	if priorGrantRevision <= 0 || observationRevision <= priorGrantRevision {
		return zero, invalidPostgresReplicationProtectedSourceTLSRetirement()
	}
	if scope.TLSRetryPriorRevision == priorGrantRevision && scope.TLSRetryObservationRevision == observationRevision {
		return PreparedInterruptedPostgresReplicationProtectedSourceTLSRetirement{
			Change: workqueue.Change{Conditions: scope.Conditions}, Grant: scope.TLSRetirement,
			Evidence: scope.TLSRetirementEvidence, ReplayRevision: scope.TLSRetirement.Revision,
		}, nil
	}
	if priorGrantRevision != scope.TLSRetirement.Revision {
		return zero, invalidPostgresReplicationProtectedSourceTLSRetirement()
	}
	recovery, err := repository.readCurrentProtectedSourceTLSRetirementRecovery(ctx, ref, revision, scope, actor, at)
	if err != nil {
		return zero, err
	}
	if recovery.RecoveryObservationRevision != observationRevision {
		return zero, invalidPostgresReplicationProtectedSourceTLSRetirement()
	}
	key := postgresReplicationProtectedSourceTLSRetirementRetryKey(ref.WorkID, priorGrantRevision)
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
		return zero, invalidPostgresReplicationProtectedSourceTLSRetirement()
	}
	observed := protectedSourceTLSRetirementRecoveryObservation{
		Observation: recovery.RecoveryObservation, Revision: observationRevision, Evidence: recovery.RecoveryObservationEvidence,
	}
	grant := newProtectedSourceTLSRetirementRetryGrant(scope.TLSRetirement, observed, actor, revision+1,
		at, at.Add(change.PostgresReplicationProtectedSourceTLSRetirementWindow), false)
	if grant.Validate(scope.Forward, scope.Receipt, scope.Install, scope.Reload, scope.RoleRetirement, actor) != nil {
		return zero, invalidPostgresReplicationProtectedSourceTLSRetirement()
	}
	raw, err := encode(
		postgresReplicationProtectedSourceTLSRetirementRetryKind,
		storedPostgresReplicationProtectedSourceTLSRetirementRetry{
			Binding: scope.protectedSourceTLSRetirementBinding(ref, actor), ExecutorRevision: scope.executorRevision,
			Prior: scope.TLSRetirement, PriorEvidence: scope.TLSRetirementEvidence, PriorParent: scope.TLSRetryPriorRevision,
			ObservationRevision: observationRevision, ObservationEvidence: recovery.RecoveryObservationEvidence,
			AdmittedAt: grant.AdmittedAt, ExpiresAt: grant.ExpiresAt,
		},
	)
	if err != nil {
		return zero, err
	}
	head, err := encode(postgresReplicationProtectedSourceTLSRetirementRetryHeadKind,
		storedPostgresReplicationProtectedSourceTLSRetirementRetryHead{Predecessor: priorGrantRevision})
	if err != nil {
		return zero, err
	}
	grant.Revision = 0
	return PreparedInterruptedPostgresReplicationProtectedSourceTLSRetirement{
		Change: workqueue.Change{
			Conditions: guards,
			Mutations: []keyvalue.Mutation{
				{Type: keyvalue.MutationPut, Key: key, Value: raw},
				{
					Type:  keyvalue.MutationPut,
					Key:   postgresReplicationProtectedSourceTLSRetirementRetryHeadKey(ref.WorkID),
					Value: head,
				},
			},
		},
		Grant: grant, Evidence: evidence(raw, scope.Cutover.Plan),
	}, nil
}

func newProtectedSourceTLSRetirementRetryGrant(grant change.PostgresReplicationProtectedSourceTLSRetirementGrant,
	observed protectedSourceTLSRetirementRecoveryObservation,
	actor workexecution.Identity, revision int64,
	admittedAt, expiresAt time.Time, replay bool,
) change.PostgresReplicationProtectedSourceTLSRetirementGrant {
	grant.Retry, grant.RetryRevision, grant.RetryEvidence = &observed.Observation, observed.Revision, observed.Evidence
	grant.Actor, grant.Revision, grant.AdmittedAt, grant.ExpiresAt, grant.Replay = actor, revision, admittedAt, expiresAt, replay
	return grant
}
