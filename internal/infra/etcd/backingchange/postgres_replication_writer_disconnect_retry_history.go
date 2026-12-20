package backingchange

import (
	"context"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

func (repository *Repository) commitInterruptedWriterDisconnectRetryAdmission(
	ctx context.Context,
	ref AttemptRef,
	grant change.PostgresReplicationWriterDisconnectRetryGrant,
	attempt workexecution.Attempt,
	guards, session []keyvalue.Condition,
	revision int64,
) (change.PostgresReplicationWriterDisconnectRetryGrant, error) {
	var zero change.PostgresReplicationWriterDisconnectRetryGrant
	preview := grant
	preview.Revision = revision + 1
	if !preview.Valid(attempt) {
		return zero, invalidInterruptedPostgresReplicationWriterFence()
	}
	raw, err := encode(
		postgresReplicationWriterDisconnectRetryKind,
		storedPostgresReplicationWriterDisconnectRetry{Attempt: ref, Grant: grant},
	)
	if err != nil {
		return zero, err
	}
	update := workqueue.Change{Mutations: []keyvalue.Mutation{{
		Type: keyvalue.MutationPut, Key: postgresReplicationWriterDisconnectRetryKey(ref.WorkID), Value: raw,
	}}}
	committed, err := repository.commitRecoveredPostgresEndpointTransition(
		ctx,
		update,
		guards,
		session,
		grant.Recovery.ObservationRevision,
	)
	if err != nil {
		return zero, err
	}
	grant.Revision = committed
	return grant, nil
}

func (repository *Repository) readInterruptedWriterDisconnectRetry(ctx context.Context, ref AttemptRef, loaded snapshot,
	scope *InterruptedPostgresReplicationWriterFence, at time.Time,
) error {
	revision := loaded.view.Work.ReadRevision
	key := postgresReplicationWriterDisconnectRetryKey(ref.WorkID)
	rows, err := repository.readExact(ctx, revision, key)
	if err != nil {
		return err
	}
	defer keyvalue.ClearValues(rows)
	guard := []keyvalue.Condition{{Key: key, ModRevision: rollbackOptionalRevision(rows[0])}}
	if scope.Grant.Revision > 0 && scope.Grant.Recovery == (change.PostgresReplicationWriterFenceGrantRecovery{}) &&
		scope.Intent.Original.Target.RestartPolicy != (change.RestartPolicy{Name: "no"}) {
		prior, _, err := repository.readPostgresReplicationWriterRestartExclusion(
			ctx,
			ref,
			loaded,
			scope.FenceRevision,
			at,
		)
		if err != nil || prior.Grant != scope.Grant {
			return invalidInterruptedPostgresReplicationWriterFence()
		}
		guard = append(guard, prior.Conditions...)
		if prior.ReplayRevision > 0 {
			scope.RestartExclusion = &prior
		}
	}
	if row := rows[0]; row != nil {
		origin, err := repository.openInterruptedWriterDisconnectRetry(ctx, ref, revision, scope, row, at)
		if err != nil {
			return err
		}
		guard = append(guard, origin)
	}
	scope.Conditions, err = joinPostgresCredentialReadConditionsWithin(
		keyvalue.MaximumDirectPostgresRestoreOperationsPerArm, scope.Conditions, guard)
	return err
}

func (repository *Repository) openInterruptedWriterDisconnectRetry(ctx context.Context, ref AttemptRef, revision int64,
	scope *InterruptedPostgresReplicationWriterFence, row *keyvalue.KeyValue, at time.Time,
) (keyvalue.Condition, error) {
	var zero keyvalue.Condition
	saved, err := decode[storedPostgresReplicationWriterDisconnectRetry](
		postgresReplicationWriterDisconnectRetryKind,
		row,
		postgresReplicationWriterDisconnectRetryKey(ref.WorkID),
		revision,
	)
	if err != nil || row.Version != 1 || saved.Attempt != ref || saved.Grant.Revision != 0 || saved.Grant.Replay ||
		saved.Grant.OriginalGrant != scope.Grant {
		return zero, invalidInterruptedPostgresReplicationWriterFence()
	}
	grant := saved.Grant
	grant.Revision, grant.Replay = row.ModRevision, true
	tag := grant.Recovery
	if !grant.Valid(scope.Forward) || grant.AdmittedAt.After(at) || tag.ExecutorRevision > scope.executorRevision ||
		!historicalPromotionRecoveryActor(ref.Executor, scope.Replacement, tag.Actor) ||
		at.Before(grant.ExpiresAt) && tag.Actor != scope.Replacement {
		return zero, invalidInterruptedPostgresReplicationWriterFence()
	}
	if prior := scope.RestartExclusion; prior != nil {
		if prior.Observation != grant.RestartExclusion || prior.ReplayRevision != grant.RestartExclusionRevision ||
			prior.Evidence != grant.RestartExclusionEvidence {
			return zero, invalidInterruptedPostgresReplicationWriterFence()
		}
	} else if grant.RestartExclusionRevision != 0 {
		return zero, invalidInterruptedPostgresReplicationWriterFence()
	}
	key := postgresReplicationWriterFencePostAdmissionObservationKey(ref.WorkID, tag.Actor, scope.Grant)
	rows, err := repository.readExact(ctx, revision, key)
	if err != nil {
		return zero, err
	}
	defer keyvalue.ClearValues(rows)
	origin, err := decode[storedPostgresReplicationWriterFenceRecoveryObservation](
		postgresReplicationWriterFenceRecoveryObservationKind, rows[0], key, revision)
	if err != nil || rows[0].Version != 1 || rows[0].ModRevision != tag.ObservationRevision ||
		evidence(rows[0].Value, scope.Cutover.Plan) != tag.ObservationEvidence || origin.Forward != ref ||
		origin.Actor != tag.Actor || origin.ExecutorRevision != tag.ExecutorRevision ||
		origin.Basis != scope.recoveryObservationBasis() || origin.RecordedAt.After(grant.AdmittedAt) ||
		origin.FreshGrantScopeSHA256 != "" || !interruptedWriterReadyForDisconnectRetry(*scope, origin.Observation) ||
		!matchesInterruptedPostgresReplicationWriterFenceRecoveryObservation(
			*scope,
			origin.Observation,
			origin.RecordedAt,
		) {
		return zero, invalidInterruptedPostgresReplicationWriterFence()
	}
	scope.DisconnectContinuation, scope.DisconnectContinuationEvidence = &grant, evidence(row.Value, scope.Cutover.Plan)
	return keyvalue.Condition{Key: key, ModRevision: rows[0].ModRevision}, nil
}
