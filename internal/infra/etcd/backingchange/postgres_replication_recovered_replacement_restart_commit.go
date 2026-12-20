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

func (repository *Repository) ConfirmInterruptedPostgresReplicationReplacementRestartDelivery(ctx context.Context,
	scope InterruptedPostgresReplicationReplacementRestart, session []keyvalue.Condition, phase ...[]keyvalue.Condition,
) error {
	if scope.Retirement.Grant == nil {
		return invalidPostgresReplicationReplacementRestart()
	}
	proof, err := scope.OriginalRetired.Reference(*scope.Retirement.Grant)
	if len(session) == 0 || err != nil || proof != scope.OriginalRetiredProof ||
		!slices.Equal(scope.guards, scope.Conditions) {
		return invalidPostgresReplicationReplacementRestart()
	}
	guards, err := joinPostgresCredentialReadConditionsWithin(keyvalue.MaximumDirectPostgresRestoreOperationsPerArm,
		append(phase, scope.guards, session)...)
	if err != nil {
		return err
	}
	return repository.confirmGrantReplay(ctx, guards, keyvalue.MaximumDirectPostgresRestoreOperationsPerArm)
}

func (repository *Repository) confirmFreshRecoveredPostgresRestartReport(
	ctx context.Context,
	ref AttemptRef,
	loaded snapshot,
	actor workexecution.Identity,
	grant executionplan.PostgresReplicationReplacementRestartGrant,
	observation executionplan.PostgresReplicationReplacementRestarted,
	scopeSHA256 string,
) error {
	if !observation.Serving.ObservedAt.Before(grant.ExpiresAt) {
		return invalidPostgresReplicationReplacementRestart()
	}
	key, revision := postgresReplicationReplacementRestartKey(ref.WorkID), loaded.view.Work.ReadRevision
	rows, err := repository.readExact(ctx, revision, key)
	if err != nil {
		return err
	}
	defer keyvalue.ClearValues(rows)
	saved, err := decode[storedPostgresReplicationReplacementRestart](
		postgresReplicationReplacementRestartKind,
		rows[0],
		key,
		revision,
	)
	if err != nil || rows[0].ModRevision != grant.Revision || !saved.Recovery.valid(ref, loaded, grant.Revision) ||
		saved.Recovery.Actor != actor || saved.Recovery.ScopeSHA256 != scopeSHA256 {
		return invalidPostgresReplicationReplacementRestart()
	}
	return nil
}

func (repository *Repository) commitRecoveredPostgresRestartReceipt(
	ctx context.Context,
	ref AttemptRef,
	scope recoveredPostgresRestartBasis,
	actor workexecution.Identity,
	session []keyvalue.Condition,
	observation executionplan.PostgresReplicationReplacementRestarted,
	proof workexecution.Input,
	scopeSHA256 string,
	at time.Time,
) (int64, workexecution.Input, error) {
	var zero workexecution.Input
	loaded, grant := scope.loaded, *scope.Grant
	revision := loaded.view.Work.ReadRevision
	key := postgresReplicationReplacementRestartedKey(ref.WorkID)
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
	observedAt := observation.Serving.ObservedAt
	if rows[0] != nil {
		saved, err := decode[storedPostgresReplicationReplacementRestarted](
			postgresReplicationReplacementRestartedKind,
			rows[0],
			key,
			revision,
		)
		if err != nil || rows[0].Version != 1 || saved.Attempt != ref || saved.Observation != observation ||
			guard.ModRevision <= grant.Revision || !saved.Recovery.valid(ref, loaded, guard.ModRevision) ||
			saved.Recovery.Actor != actor || saved.Recovery.ScopeSHA256 != scopeSHA256 ||
			!validPostgresReplicationInterruptedReceiptTime(saved.RecordedAt, observedAt, at) {
			return 0, zero, invalidPostgresReplicationReplacementRestart()
		}
		if err := repository.confirmGrantReplay(ctx, guards, keyvalue.MaximumDirectPostgresRestoreOperationsPerArm); err != nil {
			return 0, zero, err
		}
		return guard.ModRevision, proof, nil
	}
	if observedAt.Before(scope.Retirement.Forward.Deadline) ||
		at.Sub(observedAt) > postgresReplicationWriterFencePreflightAge {
		return 0, zero, invalidPostgresReplicationReplacementRestart()
	}
	value, err := encode(postgresReplicationReplacementRestartedKind, storedPostgresReplicationReplacementRestarted{
		Attempt: ref, Observation: observation, RecordedAt: at,
		Recovery: &storedPostgresReplicationRetirementRecovery{Actor: actor,
			ExecutorRevision: loaded.view.ExecutorRevision, ScopeSHA256: scopeSHA256},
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

func (repository *Repository) AdmitInterruptedPostgresReplicationReplacementRestart(
	ctx context.Context,
	ref AttemptRef,
	revision int64,
	actor workexecution.Identity,
	session []keyvalue.Condition,
	originalRetiredRevision int64,
	scopeSHA256 string,
	at time.Time,
) (InterruptedPostgresReplicationReplacementRestart, error) {
	var zero InterruptedPostgresReplicationReplacementRestart
	if len(session) == 0 || !validPostgresReplicationProtectedSetupDigest(scopeSHA256) {
		return zero, invalidPostgresReplicationReplacementRestart()
	}
	basis, err := repository.readRecoveredPostgresRestartBasis(ctx, ref, revision, actor, at, false)
	if err != nil {
		return zero, err
	}
	if basis.OriginalRetiredRevision != originalRetiredRevision {
		return zero, invalidPostgresReplicationReplacementRestart()
	}
	if basis.Grant != nil {
		scope := basis.InterruptedPostgresReplicationReplacementRestart
		return scope, repository.ConfirmInterruptedPostgresReplicationReplacementRestartDelivery(ctx, scope, session)
	}
	if basis.loaded.view.Work.Task.Task.Stop != nil || basis.loaded.view.Work.Item.Item.ForwardRevoked {
		return zero, invalidPostgresReplicationReplacementRestart()
	}
	hostFence := workqueue.HostForwardFenceKey(ref.Executor.HostID)
	guards, err := repository.requirePostgresReplicationProtectedSetupAbsenceWithin(ctx, revision,
		keyvalue.MaximumDirectPostgresRestoreOperationsPerArm, basis.guards, hostFence)
	if err != nil {
		return zero, err
	}
	record := storedPostgresReplicationReplacementRestart{
		Attempt: ref, RetiredProof: basis.OriginalRetiredProof, RetiredRev: originalRetiredRevision, Policy: basis.draft.Policy,
		AdmittedAt: at, ExpiresAt: at.Add(executionplan.PostgresReplicationReplacementRestartWindow),
		Recovery: &storedPostgresReplicationRetirementRecovery{Actor: actor,
			ExecutorRevision: basis.loaded.view.ExecutorRevision, ScopeSHA256: scopeSHA256},
	}
	raw, err := encode(postgresReplicationReplacementRestartKind, record)
	if err != nil {
		return zero, err
	}
	transaction := workqueue.Change{Mutations: []keyvalue.Mutation{{
		Type: keyvalue.MutationPut, Key: postgresReplicationReplacementRestartKey(ref.WorkID), Value: raw,
	}}}
	committed, err := repository.commitRecoveredPostgresEndpointTransition(
		ctx,
		transaction,
		guards,
		session,
		originalRetiredRevision,
	)
	if err != nil {
		return zero, err
	}
	scope, err := repository.ReadInterruptedPostgresReplicationReplacementRestart(ctx, ref, committed, actor, at)
	if err != nil {
		return zero, err
	}
	if scope.Grant == nil || scope.Grant.Revision != committed ||
		scope.OriginalRetiredProof != basis.OriginalRetiredProof {
		return zero, invalidPostgresReplicationReplacementRestart()
	}
	scope.Conditions, err = repository.requirePostgresReplicationProtectedSetupAbsenceWithin(ctx, committed,
		keyvalue.MaximumDirectPostgresRestoreOperationsPerArm, scope.guards, hostFence)
	if err != nil {
		return zero, err
	}
	scope.guards = slices.Clone(scope.Conditions)
	if err := repository.ConfirmInterruptedPostgresReplicationReplacementRestartDelivery(ctx, scope, session); err != nil {
		return zero, err
	}
	scope.Grant.Replay = false
	return scope, nil
}

func (repository *Repository) CommitInterruptedPostgresReplicationReplacementRestarted(
	ctx context.Context,
	ref AttemptRef,
	revision int64,
	actor workexecution.Identity,
	session []keyvalue.Condition,
	requested executionplan.PostgresReplicationReplacementRestartGrant,
	observation executionplan.PostgresReplicationReplacementRestarted,
	scopeSHA256 string,
	at time.Time,
) (int64, workexecution.Input, error) {
	var zero workexecution.Input
	if len(session) == 0 || !recordcodec.IsCanonicalUTC(at) ||
		!validPostgresReplicationProtectedSetupDigest(scopeSHA256) ||
		requested.Validate() != nil ||
		observation.Serving.ObservedAt.After(at) {
		return 0, zero, invalidPostgresReplicationReplacementRestart()
	}
	scope, err := repository.readRecoveredPostgresRestartBasis(ctx, ref, revision, actor, at, true)
	if err != nil {
		return 0, zero, err
	}
	if requested.Replay {
		if at.Before(requested.ExpiresAt) || observation.Serving.ObservedAt.Before(requested.ExpiresAt) {
			return 0, zero, invalidPostgresReplicationReplacementRestart()
		}
	} else if err := repository.confirmFreshRecoveredPostgresRestartReport(
		ctx, ref, scope.loaded, actor, requested, observation, scopeSHA256,
	); err != nil {
		return 0, zero, err
	}
	requested.Replay = true
	if scope.Grant == nil || *scope.Grant != requested {
		return 0, zero, invalidPostgresReplicationReplacementRestart()
	}
	proof, err := observation.Reference(requested)
	if err != nil {
		return 0, zero, err
	}
	return repository.commitRecoveredPostgresRestartReceipt(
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
