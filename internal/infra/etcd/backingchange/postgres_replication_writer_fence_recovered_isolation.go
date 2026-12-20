package backingchange

import (
	"context"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

// SealInterruptedPostgresReplicationWriterIsolation records exact isolation
// already observed after an expiring disconnect grant. It grants no host effect.
func (repository *Repository) SealInterruptedPostgresReplicationWriterIsolation(ctx context.Context,
	ref AttemptRef, revision int64, actor workexecution.Identity, at time.Time,
	resolve PostgresReplicationWriterFenceRecoveryAuthority, session []keyvalue.Condition,
) (int64, error) {
	scope, err := repository.ReadInterruptedPostgresReplicationWriterFence(ctx, ref, revision, actor, at, resolve)
	if err != nil {
		return 0, err
	}
	return repository.sealInterruptedPostgresWriterIsolation(ctx, ref, revision, scope, actor, at, session)
}

func (repository *Repository) sealInterruptedPostgresWriterIsolation(
	ctx context.Context,
	ref AttemptRef,
	revision int64,
	scope InterruptedPostgresReplicationWriterFence,
	actor workexecution.Identity,
	at time.Time,
	session []keyvalue.Condition,
) (int64, error) {
	if scope.IsolationRevision > 0 {
		if scope.Isolation.Recovery.Actor != actor {
			return 0, invalidInterruptedPostgresReplicationWriterFence()
		}
		if err := repository.confirmWriterIsolationReplay(ctx, scope, session); err != nil {
			return 0, err
		}
		return scope.IsolationRevision, nil
	}
	observed := scope.RecoveryObservation
	proof := scope.RecoveryObservationEvidence
	if !scope.Grant.Replay || scope.Grant.Revision <= 0 ||
		scope.RecoveryObservationRevision <= scope.recoveryObservationExecutorRevision || proof.Validate() != nil ||
		observed.State != change.PostgresReplicationWriterIsolated || observed.IsolationRevision != 0 ||
		observed.ObservedAt.Before(scope.Grant.ExpiresAt) && !scope.freshGrantObservation {
		return 0, invalidInterruptedPostgresReplicationWriterFence()
	}
	isolation := change.PostgresReplicationWriterFenceObservation{
		Intent: scope.Intent, GrantRevision: scope.Grant.Revision,
		ServingAbsent: true, PrivateOnly: true, RestartDisabled: true, ObservedAt: observed.ObservedAt,
		Recovery: change.PostgresReplicationWriterIsolationRecovery{Actor: actor,
			ExecutorRevision: scope.recoveryObservationExecutorRevision, ObservationRevision: scope.RecoveryObservationRevision,
			ObservationEvidence: proof},
	}
	if retry := scope.DisconnectContinuation; retry != nil {
		isolation.Recovery.DisconnectRetryRevision = retry.Revision
	}
	if !isolation.ValidRecoveredIsolation(scope.Forward, scope.Grant, revision+1) {
		return 0, invalidInterruptedPostgresReplicationWriterFence()
	}
	raw, err := encode(postgresReplicationWriterFenceObservationKind, storedPostgresReplicationWriterFenceObservation{
		Attempt: ref, Observation: isolation, RecordedAt: at,
	})
	if err != nil {
		return 0, err
	}
	update := workqueue.Change{Conditions: scope.Conditions, Mutations: []keyvalue.Mutation{{
		Type: keyvalue.MutationPut, Key: postgresReplicationWriterFenceObservationKey(ref.WorkID), Value: raw,
	}}}
	defer keyvalue.ClearMutationValues(update.Mutations)
	result, err := repository.commitPostgresServingPublication(ctx, update, session)
	keyvalue.ClearValues(result.FailureReads)
	if err != nil {
		return 0, err
	}
	if !result.Succeeded || result.Revision <= scope.RecoveryObservationRevision {
		return 0, invalidInterruptedPostgresReplicationWriterFence()
	}
	return result.Revision, nil
}

func (repository *Repository) confirmWriterIsolationReplay(ctx context.Context,
	scope InterruptedPostgresReplicationWriterFence, session []keyvalue.Condition,
) error {
	guards, err := joinPostgresCredentialReadConditionsWithin(
		keyvalue.MaximumDirectPostgresRestoreOperationsPerArm, scope.Conditions, session)
	if err != nil {
		return err
	}
	return repository.confirmGrantReplay(ctx, guards, keyvalue.MaximumDirectPostgresRestoreOperationsPerArm)
}

// ReplayInterruptedPostgresReplicationWriterIsolationObservation confirms an
// exact original diagnostic ACK after its authority produced a canonical seal.
func (repository *Repository) ReplayInterruptedPostgresReplicationWriterIsolationObservation(
	ctx context.Context,
	ref AttemptRef,
	revision int64,
	actor workexecution.Identity,
	observed change.PostgresReplicationWriterFenceRecoveryObservation,
	at time.Time,
	resolve PostgresReplicationWriterFenceRecoveryAuthority,
	session []keyvalue.Condition,
) (PreparedInterruptedPostgresReplicationWriterFenceRecoveryObservation, error) {
	var zero PreparedInterruptedPostgresReplicationWriterFenceRecoveryObservation
	scope, err := repository.ReadInterruptedPostgresReplicationWriterFence(ctx, ref, revision, actor, at, resolve)
	if err != nil {
		return zero, err
	}
	recovery := scope.Isolation.Recovery
	if recovery.Actor != actor || !scope.isolationOrigin.Equal(observed) {
		return zero, invalidInterruptedPostgresReplicationWriterFence()
	}
	if err := repository.confirmWriterIsolationReplay(ctx, scope, session); err != nil {
		return zero, err
	}
	return PreparedInterruptedPostgresReplicationWriterFenceRecoveryObservation{
		Observation: scope.isolationOrigin, Evidence: recovery.ObservationEvidence, ReplayRevision: recovery.ObservationRevision,
	}, nil
}

func (repository *Repository) bindInterruptedWriterIsolationOrigin(ctx context.Context, ref AttemptRef, revision int64,
	scope *InterruptedPostgresReplicationWriterFence, isolation PreparedPostgresReplicationWriterFenceObservation,
	deadline time.Time,
) error {
	recovered := isolation.Observation.Recovery
	if recovered == (change.PostgresReplicationWriterIsolationRecovery{}) {
		if scope.DisconnectContinuation != nil || !isolation.RecordedAt.Before(deadline) {
			return invalidInterruptedPostgresReplicationWriterFence()
		}
		return nil
	}
	if !isolation.Observation.ValidRecoveredIsolation(scope.Forward, scope.Grant, isolation.ReplayRevision) ||
		!validBridgeRetirementActor(ref.Executor, scope.Replacement, recovered.Actor) ||
		recovered.ExecutorRevision > scope.executorRevision {
		return invalidInterruptedPostgresReplicationWriterFence()
	}
	if retry := scope.DisconnectContinuation; retry != nil {
		if recovered.DisconnectRetryRevision != retry.Revision || recovered.ObservationRevision <= retry.Revision {
			return invalidInterruptedPostgresReplicationWriterFence()
		}
	} else if recovered.DisconnectRetryRevision != 0 {
		return invalidInterruptedPostgresReplicationWriterFence()
	}
	key := postgresReplicationWriterFenceRetryObservationKey(ref.WorkID, recovered.Actor, scope.Grant,
		scope.DisconnectContinuation)
	rows, err := repository.readExact(ctx, revision, key)
	if err != nil {
		return err
	}
	defer keyvalue.ClearValues(rows)
	row := rows[0]
	saved, err := decode[storedPostgresReplicationWriterFenceRecoveryObservation](
		postgresReplicationWriterFenceRecoveryObservationKind, row, key, revision)
	originScope := *scope
	originScope.Replacement = recovered.Actor
	if err != nil || row.Version != 1 || row.ModRevision != recovered.ObservationRevision ||
		evidence(row.Value, scope.Cutover.Plan) != recovered.ObservationEvidence ||
		saved.Forward != ref || saved.Actor != recovered.Actor || saved.ExecutorRevision != recovered.ExecutorRevision ||
		saved.Basis != scope.recoveryObservationBasis() || saved.RecordedAt.After(isolation.RecordedAt) ||
		saved.Observation.State != change.PostgresReplicationWriterIsolated ||
		!saved.Observation.ObservedAt.Equal(isolation.Observation.ObservedAt) ||
		!matchesInterruptedPostgresReplicationWriterFenceRecoveryObservation(
			*scope,
			saved.Observation,
			saved.RecordedAt,
		) ||
		!validWriterFenceObservationAdmission(originScope, saved.Observation, saved.FreshGrantScopeSHA256) {
		return invalidInterruptedPostgresReplicationWriterFence()
	}
	scope.isolationOrigin = saved.Observation
	scope.Conditions, err = joinPostgresCredentialReadConditionsWithin(
		keyvalue.MaximumDirectPostgresRestoreOperationsPerArm,
		scope.Conditions, []keyvalue.Condition{{Key: key, ModRevision: row.ModRevision}})
	return err
}
