package backingchange

import (
	"context"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

// PrepareInterruptedPostgresReplicationProtectedSourceReloadRetry binds a new
// one-use grant to the post-expiry pre-state proof. The active round and the
// immutable grant are committed together, competing with a positive receipt.
func (repository *Repository) PrepareInterruptedPostgresReplicationProtectedSourceReloadRetry(
	ctx context.Context, ref AttemptRef, revision int64, actor workexecution.Identity,
	priorGrantRevision, observationRevision int64, at time.Time,
) (PreparedInterruptedPostgresReplicationProtectedSourceReload, error) {
	var zero PreparedInterruptedPostgresReplicationProtectedSourceReload
	scope, err := repository.ReadInterruptedPostgresReplicationProtectedSourceReload(ctx, ref, revision, actor, at)
	if err != nil {
		return zero, err
	}
	if priorGrantRevision <= 0 || observationRevision <= priorGrantRevision {
		return zero, invalidPostgresReplicationProtectedSourceReload()
	}
	if scope.ReloadRetryPriorRevision == priorGrantRevision && scope.Reload.ObservationRevision == observationRevision {
		return PreparedInterruptedPostgresReplicationProtectedSourceReload{
			Change: workqueue.Change{Conditions: scope.Conditions}, Grant: scope.Reload,
			Evidence: scope.ReloadEvidence, ReplayRevision: scope.Reload.Revision,
		}, nil
	}
	if priorGrantRevision != scope.Reload.Revision {
		return zero, invalidPostgresReplicationProtectedSourceReload()
	}
	recovery, err := repository.readCurrentProtectedSourceReloadRecovery(ctx, ref, revision, scope, actor, at)
	if err != nil {
		return zero, err
	}
	if recovery.RecoveryObservationRevision != observationRevision {
		return zero, invalidPostgresReplicationProtectedSourceReload()
	}
	key := postgresReplicationProtectedSourceReloadRetryKey(ref.WorkID, priorGrantRevision)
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
		return zero, invalidPostgresReplicationProtectedSourceReload()
	}
	observed := protectedSourceReloadRecoveryObservation{
		Observation: recovery.RecoveryObservation, Revision: observationRevision, Evidence: recovery.RecoveryObservationEvidence,
	}
	grant := newProtectedSourceReloadRetryGrant(scope.Reload, observed, actor, revision+1,
		at, at.Add(change.PostgresReplicationProtectedSourceReloadWindow), false)
	if grant.Validate(scope.Forward, scope.Receipt, scope.Install, actor) != nil {
		return zero, invalidPostgresReplicationProtectedSourceReload()
	}
	raw, err := encode(
		postgresReplicationProtectedSourceReloadRetryKind,
		storedPostgresReplicationProtectedSourceReloadRetry{
			Binding: scope.protectedSourceRecoveryBinding(ref), ExecutorRevision: scope.executorRevision,
			Prior: scope.Reload, PriorEvidence: scope.ReloadEvidence, PriorParent: scope.ReloadRetryPriorRevision,
			ObservationRevision: observationRevision, ObservationEvidence: observed.Evidence,
			AdmittedAt: grant.AdmittedAt, ExpiresAt: grant.ExpiresAt,
		},
	)
	if err != nil {
		return zero, err
	}
	head, err := encode(postgresReplicationProtectedSourceReloadRetryHeadKind,
		storedPostgresReplicationProtectedSourceReloadRetryHead{Predecessor: priorGrantRevision})
	if err != nil {
		return zero, err
	}
	grant.Revision = 0
	return PreparedInterruptedPostgresReplicationProtectedSourceReload{
		Change: workqueue.Change{
			Conditions: guards,
			Mutations: []keyvalue.Mutation{
				{Type: keyvalue.MutationPut, Key: key, Value: raw},
				{
					Type:  keyvalue.MutationPut,
					Key:   postgresReplicationProtectedSourceReloadRetryHeadKey(ref.WorkID),
					Value: head,
				},
			},
		},
		Grant: grant, Evidence: evidence(raw, scope.Cutover.Plan),
	}, nil
}

func newProtectedSourceReloadRetryGrant(grant change.PostgresReplicationProtectedSourceReloadGrant,
	observed protectedSourceReloadRecoveryObservation, actor workexecution.Identity, revision int64,
	admittedAt, expiresAt time.Time, replay bool,
) change.PostgresReplicationProtectedSourceReloadGrant {
	grant.RetryPredecessorRevision = grant.Revision
	grant.Observation, grant.ObservationRevision, grant.ObservationEvidence = observed.Observation.Observation, observed.Revision, observed.Evidence
	grant.Actor, grant.Revision, grant.AdmittedAt, grant.ExpiresAt, grant.Replay = actor, revision, admittedAt, expiresAt, replay
	return grant
}
