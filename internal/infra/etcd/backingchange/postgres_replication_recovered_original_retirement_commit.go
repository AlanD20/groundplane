package backingchange

import (
	"context"
	"slices"
	"time"

	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/recordcodec"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

func (repository *Repository) ConfirmInterruptedPostgresReplicationOriginalRetirementDelivery(ctx context.Context,
	scope InterruptedPostgresReplicationOriginalRetirement, session []keyvalue.Condition, phase ...[]keyvalue.Condition,
) error {
	if len(session) == 0 || scope.Basis.Validate() != nil || !slices.Equal(scope.guards, scope.Conditions) {
		return invalidPostgresReplicationOriginalRetirement()
	}
	guards, err := joinPostgresCredentialReadConditionsWithin(keyvalue.MaximumDirectPostgresRestoreOperationsPerArm,
		append(phase, scope.guards, session)...)
	if err != nil {
		return err
	}
	return repository.confirmGrantReplay(ctx, guards, keyvalue.MaximumDirectPostgresRestoreOperationsPerArm)
}

func (repository *Repository) AdmitInterruptedPostgresReplicationOriginalRetirement(ctx context.Context,
	ref AttemptRef, revision int64, actor workexecution.Identity, session []keyvalue.Condition, servingRevision int64,
	scopeSHA256 string, at time.Time,
) (InterruptedPostgresReplicationOriginalRetirement, error) {
	var zero InterruptedPostgresReplicationOriginalRetirement
	if len(session) == 0 || !validPostgresReplicationProtectedSetupDigest(scopeSHA256) {
		return zero, invalidPostgresReplicationOriginalRetirement()
	}
	basis, err := repository.readRecoveredPostgresRetirementBasis(ctx, ref, revision, actor, at, false)
	if err != nil {
		return zero, err
	}
	if basis.Basis.ServingRevision != servingRevision {
		return zero, invalidPostgresReplicationOriginalRetirement()
	}
	if basis.Grant != nil {
		scope := basis.InterruptedPostgresReplicationOriginalRetirement
		return scope, repository.ConfirmInterruptedPostgresReplicationOriginalRetirementDelivery(ctx, scope, session)
	}
	if basis.loaded.view.Work.Task.Task.Stop != nil || basis.loaded.view.Work.Item.Item.ForwardRevoked {
		return zero, invalidPostgresReplicationOriginalRetirement()
	}
	guards, err := repository.requirePostgresReplicationProtectedSetupAbsenceWithin(
		ctx,
		revision,
		keyvalue.MaximumDirectPostgresRestoreOperationsPerArm,
		basis.guards,
		workqueue.HostForwardFenceKey(ref.Executor.HostID),
	)
	if err != nil {
		return zero, err
	}
	record := storedPostgresReplicationOriginalRetirement{Attempt: ref, Basis: basis.Basis, AdmittedAt: at,
		ExpiresAt: at.Add(executionplan.PostgresReplicationOriginalRetirementWindow),
		Recovery: &storedPostgresReplicationRetirementRecovery{
			Actor:            actor,
			ExecutorRevision: basis.loaded.view.ExecutorRevision,
			ScopeSHA256:      scopeSHA256,
		}}
	raw, err := encode(postgresReplicationOriginalRetirementKind, record)
	if err != nil {
		return zero, err
	}
	transaction := workqueue.Change{Mutations: []keyvalue.Mutation{{Type: keyvalue.MutationPut,
		Key: postgresReplicationOriginalRetirementKey(ref.WorkID), Value: raw}}}
	committed, err := repository.commitRecoveredPostgresEndpointTransition(
		ctx,
		transaction,
		guards,
		session,
		servingRevision,
	)
	if err != nil {
		return zero, err
	}
	scope, err := repository.ReadInterruptedPostgresReplicationOriginalRetirement(ctx, ref, committed, actor, at)
	if err != nil {
		return zero, err
	}
	if scope.Grant == nil || scope.Grant.Revision != committed || scope.Basis != basis.Basis {
		return zero, invalidPostgresReplicationOriginalRetirement()
	}
	scope.Conditions, err = repository.requirePostgresReplicationProtectedSetupAbsenceWithin(
		ctx,
		committed,
		keyvalue.MaximumDirectPostgresRestoreOperationsPerArm,
		scope.guards,
		workqueue.HostForwardFenceKey(ref.Executor.HostID),
	)
	if err != nil {
		return zero, err
	}
	if err != nil {
		return zero, err
	}
	scope.guards = slices.Clone(scope.Conditions)
	if err := repository.ConfirmInterruptedPostgresReplicationOriginalRetirementDelivery(ctx, scope, session); err != nil {
		return zero, err
	}
	scope.Grant.Replay = false
	return scope, nil
}

func (repository *Repository) commitRecoveredPostgresRetirementReceipt(
	ctx context.Context,
	ref AttemptRef,
	scope recoveredPostgresRetirementBasis,
	actor workexecution.Identity,
	session []keyvalue.Condition,
	observation executionplan.PostgresReplicationOriginalRetired,
	proof workexecution.Input,
	scopeSHA256 string,
	at time.Time,
) (int64, workexecution.Input, error) {
	var zero workexecution.Input
	loaded, grant := scope.loaded, *scope.Grant
	revision := loaded.view.Work.ReadRevision
	key := postgresReplicationOriginalRetiredKey(ref.WorkID)
	rows, err := repository.readExact(ctx, revision, key)
	if err != nil {
		return 0, zero, err
	}
	defer keyvalue.ClearValues(rows)
	guard := keyvalue.Condition{Key: key, ModRevision: rollbackOptionalRevision(rows[0])}
	guards, err := joinPostgresCredentialReadConditionsWithin(keyvalue.MaximumDirectPostgresRestoreOperationsPerArm,
		scope.guards, session, []keyvalue.Condition{guard})
	if err != nil {
		return 0, zero, err
	}
	if rows[0] != nil {
		saved, err := decode[storedPostgresReplicationOriginalRetired](
			postgresReplicationOriginalRetiredKind,
			rows[0],
			key,
			revision,
		)
		if err != nil || rows[0].Version != 1 || saved.Attempt != ref || saved.Observation != observation ||
			guard.ModRevision <= grant.Revision || !saved.Recovery.valid(ref, loaded, guard.ModRevision) ||
			saved.Recovery.Actor != actor || saved.Recovery.ScopeSHA256 != scopeSHA256 ||
			!validPostgresReplicationInterruptedReceiptTime(saved.RecordedAt, observation.ObservedAt, at) {
			return 0, zero, invalidPostgresReplicationOriginalRetirement()
		}
		if err := repository.confirmGrantReplay(ctx, guards, keyvalue.MaximumDirectPostgresRestoreOperationsPerArm); err != nil {
			return 0, zero, err
		}
		return guard.ModRevision, proof, nil
	}
	if observation.ObservedAt.Before(scope.Forward.Deadline) ||
		at.Sub(observation.ObservedAt) > postgresReplicationWriterFencePreflightAge {
		return 0, zero, invalidPostgresReplicationOriginalRetirement()
	}
	value, err := encode(postgresReplicationOriginalRetiredKind, storedPostgresReplicationOriginalRetired{
		Attempt: ref, Observation: observation, RecordedAt: at,
		Recovery: &storedPostgresReplicationRetirementRecovery{
			Actor:            actor,
			ExecutorRevision: loaded.view.ExecutorRevision,
			ScopeSHA256:      scopeSHA256,
		},
	})
	if err != nil {
		return 0, zero, err
	}
	transaction := workqueue.Change{
		Mutations: []keyvalue.Mutation{{Type: keyvalue.MutationPut, Key: key, Value: value}},
	}
	committed, err := repository.commitRecoveredPostgresEndpointTransition(
		ctx,
		transaction,
		guards,
		nil,
		grant.Revision,
	)
	if err != nil {
		return 0, zero, err
	}
	return committed, proof, nil
}

func (repository *Repository) CommitInterruptedPostgresReplicationOriginalRetired(
	ctx context.Context,
	ref AttemptRef,
	revision int64,
	actor workexecution.Identity,
	session []keyvalue.Condition,
	requested executionplan.PostgresReplicationOriginalRetirementGrant,
	observation executionplan.PostgresReplicationOriginalRetired,
	scopeSHA256 string,
	at time.Time,
) (int64, workexecution.Input, error) {
	var zero workexecution.Input
	if len(session) == 0 || !recordcodec.IsCanonicalUTC(at) ||
		!validPostgresReplicationProtectedSetupDigest(scopeSHA256) ||
		requested.Validate() != nil ||
		observation.ObservedAt.After(at) {
		return 0, zero, invalidPostgresReplicationOriginalRetirement()
	}
	scope, err := repository.readRecoveredPostgresRetirementBasis(ctx, ref, revision, actor, at, true)
	if err != nil {
		return 0, zero, err
	}
	if requested.Replay {
		if at.Before(requested.ExpiresAt) || observation.ObservedAt.Before(requested.ExpiresAt) {
			return 0, zero, invalidPostgresReplicationOriginalRetirement()
		}
	} else if err := repository.confirmFreshRecoveredPostgresRetirementReport(ctx, ref, scope.loaded,
		actor, requested, observation, scopeSHA256); err != nil {
		return 0, zero, err
	}
	requested.Replay = true
	if scope.Grant == nil || *scope.Grant != requested {
		return 0, zero, invalidPostgresReplicationOriginalRetirement()
	}
	proof, err := observation.Reference(requested)
	if err != nil {
		return 0, zero, err
	}
	return repository.commitRecoveredPostgresRetirementReceipt(
		ctx,
		ref,
		scope,
		actor,
		session,
		observation,
		proof,
		scopeSHA256,
		at,
	)
}

func (repository *Repository) confirmFreshRecoveredPostgresRetirementReport(
	ctx context.Context,
	ref AttemptRef,
	loaded snapshot,
	actor workexecution.Identity,
	grant executionplan.PostgresReplicationOriginalRetirementGrant,
	observation executionplan.PostgresReplicationOriginalRetired,
	scopeSHA256 string,
) error {
	if !observation.ObservedAt.Before(grant.ExpiresAt) {
		return invalidPostgresReplicationOriginalRetirement()
	}
	key, revision := postgresReplicationOriginalRetirementKey(ref.WorkID), loaded.view.Work.ReadRevision
	rows, err := repository.readExact(ctx, revision, key)
	if err != nil {
		return err
	}
	defer keyvalue.ClearValues(rows)
	saved, err := decode[storedPostgresReplicationOriginalRetirement](
		postgresReplicationOriginalRetirementKind,
		rows[0],
		key,
		revision,
	)
	if err != nil || rows[0].ModRevision != grant.Revision || !saved.Recovery.valid(ref, loaded, grant.Revision) ||
		saved.Recovery.Actor != actor || saved.Recovery.ScopeSHA256 != scopeSHA256 {
		return invalidPostgresReplicationOriginalRetirement()
	}
	return nil
}
