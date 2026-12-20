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

func (repository *Repository) ConfirmInterruptedPostgresReplicationWriterFenceAttachedDelivery(ctx context.Context,
	scope InterruptedPostgresReplicationWriterFence, session []keyvalue.Condition,
) error {
	if len(session) == 0 || scope.Grant.Revision != 0 || scope.RecoveryObservationRevision <= 0 ||
		scope.RecoveryObservationEvidence.Validate() != nil ||
		scope.RecoveryObservation.State != change.PostgresReplicationWriterAttached ||
		!slices.Equal(scope.Conditions, scope.deliveryGuards) {
		return invalidInterruptedPostgresReplicationWriterFence()
	}
	return repository.confirmWriterIsolationReplay(ctx, scope, session)
}

func (repository *Repository) CommitInterruptedPostgresReplicationWriterFenceResult(ctx context.Context,
	ref AttemptRef, revision int64, actor workexecution.Identity, requested change.PostgresReplicationWriterFenceGrant,
	observed change.PostgresReplicationWriterFenceRecoveryObservation, scopeSHA256 string, at time.Time,
	resolve PostgresReplicationWriterFenceRecoveryAuthority, session []keyvalue.Condition,
) (PreparedInterruptedPostgresReplicationWriterFenceRecoveryObservation, int64, error) {
	var zero PreparedInterruptedPostgresReplicationWriterFenceRecoveryObservation
	if len(session) == 0 || requested.Replay || requested.Recovery.Actor != actor ||
		requested.Recovery.ScopeSHA256 != scopeSHA256 ||
		observed.State != change.PostgresReplicationWriterIsolated || observed.ObservedAt.Before(requested.AdmittedAt) ||
		!observed.ObservedAt.Before(requested.ExpiresAt) || observed.ObservedAt.After(at) {
		return zero, 0, invalidInterruptedPostgresReplicationWriterFence()
	}
	scope, err := repository.ReadInterruptedPostgresReplicationWriterFence(ctx, ref, revision, actor, at, resolve)
	if err != nil {
		return zero, 0, err
	}
	requested.Replay = true
	if scope.Grant != requested {
		return zero, 0, invalidInterruptedPostgresReplicationWriterFence()
	}
	return repository.commitFreshInterruptedWriterIsolationResult(ctx, ref, revision, actor, scope, observed,
		scopeSHA256, at, resolve, session)
}

func (repository *Repository) commitFreshInterruptedWriterIsolationResult(ctx context.Context,
	ref AttemptRef, revision int64, actor workexecution.Identity, scope InterruptedPostgresReplicationWriterFence,
	observed change.PostgresReplicationWriterFenceRecoveryObservation, scopeSHA256 string, at time.Time,
	resolve PostgresReplicationWriterFenceRecoveryAuthority, session []keyvalue.Condition,
) (PreparedInterruptedPostgresReplicationWriterFenceRecoveryObservation, int64, error) {
	var zero PreparedInterruptedPostgresReplicationWriterFenceRecoveryObservation
	if scope.IsolationRevision > 0 {
		saved, err := repository.ReplayInterruptedPostgresReplicationWriterIsolationObservation(
			ctx, ref, revision, actor, observed, at, resolve, session)
		return saved, scope.IsolationRevision, err
	}
	if scope.RecoveryObservationRevision == 0 &&
		at.Sub(observed.ObservedAt) > postgresReplicationWriterFencePreflightAge {
		return zero, 0, invalidInterruptedPostgresReplicationWriterFence()
	}
	proof, err := prepareInterruptedWriterFenceObservation(ref, actor, scope, observed, at, scopeSHA256)
	if err != nil {
		return zero, 0, err
	}
	recorded, err := repository.CommitInterruptedPostgresReplicationWriterFenceRecoveryObservation(ctx, proof, session)
	if err != nil {
		return zero, 0, err
	}
	sealed, err := repository.SealInterruptedPostgresReplicationWriterIsolation(
		ctx,
		ref,
		max(revision, recorded),
		actor,
		at,
		resolve,
		session,
	)
	if err != nil {
		return zero, 0, err
	}
	proof.ReplayRevision, proof.Change.Mutations = recorded, nil
	return proof, sealed, nil
}

// AdmitInterruptedPostgresReplicationWriterFence reserves one disconnect
// after the same replacement durably observed the original still attached.
// The ordinary physical grant key remains the unique one-use authority.
func (repository *Repository) AdmitInterruptedPostgresReplicationWriterFence(ctx context.Context,
	ref AttemptRef, revision int64, actor workexecution.Identity, observationRevision int64,
	observationEvidence workexecution.Input, scopeSHA256 string, at time.Time,
	resolve PostgresReplicationWriterFenceRecoveryAuthority, session []keyvalue.Condition,
) (PreparedPostgresReplicationWriterFence, error) {
	var zero PreparedPostgresReplicationWriterFence
	if len(session) == 0 || observationRevision <= 0 || observationEvidence.Validate() != nil ||
		!validPostgresReplicationProtectedSetupDigest(scopeSHA256) {
		return zero, invalidInterruptedPostgresReplicationWriterFence()
	}
	scope, err := repository.ReadInterruptedPostgresReplicationWriterFence(ctx, ref, revision, actor, at, resolve)
	if err != nil {
		return zero, err
	}
	if scope.Grant.Revision != 0 {
		recovery := scope.Grant.Recovery
		if recovery.Actor != actor || recovery.ObservationRevision != observationRevision ||
			recovery.ObservationEvidence != observationEvidence || recovery.ScopeSHA256 != scopeSHA256 {
			return zero, invalidInterruptedPostgresReplicationWriterFence()
		}
		if err := repository.confirmWriterIsolationReplay(ctx, scope, session); err != nil {
			return zero, err
		}
		return PreparedPostgresReplicationWriterFence{Standby: scope.Standby.Standby, Grant: scope.Grant,
			ReplayRevision: scope.Grant.Revision, Change: workqueue.Change{Conditions: scope.Conditions}}, nil
	}
	observed := scope.RecoveryObservation
	preflight := change.PostgresReplicationWriterFencePreflight{Intent: scope.Intent, ExactlyReviewedEndpoints: true,
		ObservedAt: observed.ObservedAt}
	if scope.RecoveryObservationRevision != observationRevision ||
		scope.RecoveryObservationEvidence != observationEvidence ||
		observed.State != change.PostgresReplicationWriterAttached {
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
	record := storedPostgresReplicationWriterFence{
		Attempt:       ref,
		Preflight:     preflight,
		ServingGuards: scope.servingGuards,
		AdmittedAt:    at,
		ExpiresAt:     at.Add(change.PostgresReplicationWriterFenceWindow),
		Recovery: change.PostgresReplicationWriterFenceGrantRecovery{
			Actor: actor, ExecutorRevision: scope.recoveryObservationExecutorRevision, ObservationRevision: observationRevision,
			ObservationEvidence: observationEvidence, ScopeSHA256: scopeSHA256,
		},
	}
	if !record.grant(revision+1, false).ValidRecovery(scope.Forward) ||
		!validStoredPostgresReplicationWriterFencePreflight(record, scope.Intent, scope.Forward.Deadline) {
		return zero, invalidInterruptedPostgresReplicationWriterFence()
	}
	raw, err := encode(postgresReplicationWriterFenceKind, record)
	if err != nil {
		return zero, err
	}
	update := workqueue.Change{Mutations: []keyvalue.Mutation{{
		Type: keyvalue.MutationPut, Key: postgresReplicationWriterFenceKey(ref.WorkID), Value: raw,
	}}}
	committed, err := repository.commitRecoveredPostgresEndpointTransition(
		ctx,
		update,
		guards,
		session,
		observationRevision,
	)
	if err != nil {
		return zero, err
	}
	grant := record.grant(committed, false)
	if !grant.ValidRecovery(scope.Forward) {
		return zero, invalidInterruptedPostgresReplicationWriterFence()
	}
	return PreparedPostgresReplicationWriterFence{Standby: scope.Standby.Standby, Grant: grant}, nil
}

func (repository *Repository) confirmHistoricalRecoveredWriterFenceAdmission(
	ctx context.Context,
	ref AttemptRef,
	loaded snapshot,
	scope *InterruptedPostgresReplicationWriterFence,
	at time.Time,
) error {
	tag := scope.Grant.Recovery
	if tag == (change.PostgresReplicationWriterFenceGrantRecovery{}) {
		if scope.Grant.Revision >= scope.executorRevision {
			return invalidInterruptedPostgresReplicationWriterFence()
		}
		return nil
	}
	if !scope.Grant.ValidRecovery(scope.Forward) || tag.ExecutorRevision > scope.executorRevision ||
		!historicalPromotionRecoveryActor(ref.Executor, scope.Replacement, tag.Actor) {
		return invalidInterruptedPostgresReplicationWriterFence()
	}
	revision := loaded.view.Work.ReadRevision
	key := postgresReplicationWriterFenceRecoveryObservationKey(ref.WorkID, tag.Actor)
	rows, err := repository.readExact(ctx, revision, key)
	if err != nil {
		return err
	}
	defer keyvalue.ClearValues(rows)
	row := rows[0]
	original, err := decode[storedPostgresReplicationWriterFenceRecoveryObservation](
		postgresReplicationWriterFenceRecoveryObservationKind, row, key, revision)
	prior := *scope
	prior.Grant, prior.GrantEvidence = change.PostgresReplicationWriterFenceGrant{}, workexecution.Input{}
	prior.Isolation, prior.IsolationRevision, prior.IsolationEvidence = change.PostgresReplicationWriterFenceObservation{}, 0, workexecution.Input{}
	prior.DrainGrant, prior.Drain, prior.DrainRevision, prior.DrainEvidence = nil, change.PostgresReplicationWriterDrainObservation{}, 0, workexecution.Input{}
	if err != nil || row.Version != 1 || row.ModRevision != tag.ObservationRevision ||
		evidence(
			row.Value,
			scope.Cutover.Plan,
		) != tag.ObservationEvidence || original.Forward != ref || original.Actor != tag.Actor ||
		original.ExecutorRevision != tag.ExecutorRevision || original.Basis != prior.recoveryObservationBasis() ||
		original.Observation.State != change.PostgresReplicationWriterAttached ||
		!original.Observation.ObservedAt.Equal(scope.Grant.Preflight.ObservedAt) ||
		original.RecordedAt.After(scope.Grant.AdmittedAt) || original.RecordedAt.After(at) ||
		!matchesInterruptedPostgresReplicationWriterFenceRecoveryObservation(
			prior,
			original.Observation,
			original.RecordedAt,
		) {
		return invalidInterruptedPostgresReplicationWriterFence()
	}
	scope.Conditions, err = joinPostgresCredentialReadConditionsWithin(
		keyvalue.MaximumDirectPostgresRestoreOperationsPerArm,
		scope.Conditions,
		[]keyvalue.Condition{{Key: key, ModRevision: tag.ObservationRevision}},
	)
	return err
}
