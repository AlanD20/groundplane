package backingchange

import (
	"context"
	"slices"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

const postgresReplicationWriterDisconnectRetryKind = "postgres-replication-writer-disconnect-retry"

type storedPostgresReplicationWriterDisconnectRetry struct {
	Attempt AttemptRef                                           `json:"attempt"`
	Grant   change.PostgresReplicationWriterDisconnectRetryGrant `json:"grant"`
}

func postgresReplicationWriterDisconnectRetryKey(workID string) string {
	return StateKey(workID) + "/postgres-replication-writer-disconnect-retry"
}

func (repository *Repository) ConfirmInterruptedPostgresReplicationWriterDisconnectContinuationDelivery(
	ctx context.Context,
	scope InterruptedPostgresReplicationWriterFence,
	session []keyvalue.Condition,
) error {
	if len(session) == 0 || scope.DisconnectContinuation != nil || scope.IsolationRevision > 0 ||
		scope.RecoveryObservationRevision <= scope.Grant.Revision || scope.RecoveryObservationEvidence.Validate() != nil ||
		!slices.Equal(scope.Conditions, scope.deliveryGuards) ||
		!interruptedWriterReadyForDisconnectRetry(scope, scope.RecoveryObservation) {
		return invalidInterruptedPostgresReplicationWriterFence()
	}
	return repository.confirmWriterIsolationReplay(ctx, scope, session)
}

func interruptedWriterReadyForDisconnectRetry(scope InterruptedPostgresReplicationWriterFence,
	observed change.PostgresReplicationWriterFenceRecoveryObservation,
) bool {
	if scope.Grant.Revision <= 0 || !scope.Grant.Replay || observed.GrantRevision != scope.Grant.Revision ||
		observed.IsolationRevision != 0 || observed.DrainGrantRevision != 0 || observed.DrainRevision != 0 ||
		observed.DisconnectRetryRevision != 0 || observed.ObservedAt.Before(scope.Grant.ExpiresAt) {
		return false
	}
	if scope.Intent.Original.Target.RestartPolicy == (change.RestartPolicy{Name: "no"}) {
		return observed.State == change.PostgresReplicationWriterAttached
	}
	return observed.State == change.PostgresReplicationWriterRestartDisabled && scope.RestartExclusion != nil &&
		scope.RestartExclusion.ReplayRevision > scope.Grant.Revision && scope.RestartExclusion.Grant == scope.Grant &&
		scope.RestartExclusion.Observation.UpdateCompleted
}

// AdmitInterruptedPostgresReplicationWriterDisconnectContinuation allows one
// exact disconnect without retrying an ambiguous restart-policy update.
func (repository *Repository) AdmitInterruptedPostgresReplicationWriterDisconnectContinuation(ctx context.Context,
	ref AttemptRef, revision int64, actor workexecution.Identity, observationRevision int64,
	observationEvidence workexecution.Input, scopeSHA256 string, at time.Time,
	resolve PostgresReplicationWriterFenceRecoveryAuthority, session []keyvalue.Condition,
) (change.PostgresReplicationWriterDisconnectRetryGrant, error) {
	var zero change.PostgresReplicationWriterDisconnectRetryGrant
	if len(session) == 0 || observationRevision <= 0 || observationEvidence.Validate() != nil ||
		!validPostgresReplicationProtectedSetupDigest(scopeSHA256) {
		return zero, invalidInterruptedPostgresReplicationWriterFence()
	}
	scope, err := repository.ReadInterruptedPostgresReplicationWriterFence(ctx, ref, revision, actor, at, resolve)
	if err != nil {
		return zero, err
	}
	if saved := scope.DisconnectContinuation; saved != nil {
		tag := saved.Recovery
		if tag.Actor != actor || tag.ObservationRevision != observationRevision ||
			tag.ObservationEvidence != observationEvidence || tag.ScopeSHA256 != scopeSHA256 {
			return zero, invalidInterruptedPostgresReplicationWriterFence()
		}
		if err := repository.confirmWriterIsolationReplay(ctx, scope, session); err != nil {
			return zero, err
		}
		return *saved, nil
	}
	if scope.RecoveryObservationRevision != observationRevision ||
		scope.RecoveryObservationEvidence != observationEvidence ||
		scope.IsolationRevision != 0 ||
		scope.RecoveryObservationRecordedAt.After(at) ||
		!interruptedWriterReadyForDisconnectRetry(scope, scope.RecoveryObservation) {
		return zero, invalidInterruptedPostgresReplicationWriterFence()
	}
	loaded, err := repository.load(ctx, ref, revision)
	if err != nil {
		return zero, err
	}
	if loaded.view.Work.Task.Task.Stop != nil || loaded.view.Work.Item.Item.ForwardRevoked {
		return zero, invalidInterruptedPostgresReplicationWriterFence()
	}
	guards, err := repository.recoveredPostgresRetirementGuards(ctx, loaded, scope.Conditions)
	if err != nil {
		return zero, err
	}
	guards, err = repository.requirePostgresReplicationProtectedSetupAbsenceWithin(
		ctx,
		revision,
		keyvalue.MaximumDirectPostgresRestoreOperationsPerArm,
		guards,
		workqueue.HostForwardFenceKey(ref.Executor.HostID),
	)
	if err != nil {
		return zero, err
	}
	grant := change.PostgresReplicationWriterDisconnectRetryGrant{
		OriginalGrant: scope.Grant, AdmittedAt: at, ExpiresAt: at.Add(change.PostgresReplicationWriterFenceWindow),
		Recovery: change.PostgresReplicationWriterFenceGrantRecovery{
			Actor: actor, ExecutorRevision: scope.recoveryObservationExecutorRevision, ObservationRevision: observationRevision,
			ObservationEvidence: observationEvidence, ScopeSHA256: scopeSHA256,
		},
	}
	if prior := scope.RestartExclusion; prior != nil {
		grant.RestartExclusion, grant.RestartExclusionRevision, grant.RestartExclusionEvidence = prior.Observation, prior.ReplayRevision, prior.Evidence
	}
	return repository.commitInterruptedWriterDisconnectRetryAdmission(
		ctx,
		ref,
		grant,
		scope.Forward,
		guards,
		session,
		revision,
	)
}
