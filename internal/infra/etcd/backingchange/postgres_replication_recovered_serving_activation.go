package backingchange

import (
	"context"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/postgres16protocol"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

type storedPostgresReplicationRecoveredActivation struct {
	Actor            workexecution.Identity                          `json:"actor"`
	ExecutorRevision int64                                           `json:"executor_revision"`
	ScopeSHA256      string                                          `json:"scope_sha256"`
	Observed         executionplan.PostgresReplicationServingStarted `json:"observed"`
	RecordedAt       time.Time                                       `json:"recorded_at"`
	History          [6]workexecution.Input                          `json:"history"`
}

// CommitInterruptedPostgresReplicationServingActivation joins a fresh verify
// of the previously started process to the ordinary EnableCandidate receipt.
// The transaction retains ownership of both runtimes and their resources.
func (repository *Repository) CommitInterruptedPostgresReplicationServingActivation(
	ctx context.Context,
	ref AttemptRef,
	revision int64,
	actor workexecution.Identity,
	session []keyvalue.Condition,
	startedRevision int64,
	startedEvidence workexecution.Input,
	observed executionplan.PostgresReplicationServingStarted,
	scopeSHA256 string,
	at time.Time,
) (int64, change.Receipt, error) {
	var zero change.Receipt
	if !validBridgeRetirementActor(ref.Executor, actor, actor) || ref.validate() != nil ||
		startedRevision <= 0 || startedEvidence.Validate() != nil ||
		!validPostgresReplicationProtectedSetupDigest(scopeSHA256) {
		return 0, zero, invalidPostgresReplicationEnableCandidate()
	}
	key := postgresReplicationEnableCandidateKey(ref.WorkID)
	rows, err := repository.readExact(ctx, revision, key, ReceiptKey(ref.WorkID, 4))
	if err != nil {
		return 0, zero, err
	}
	defer keyvalue.ClearValues(rows)
	if rows[0] != nil || rows[1] != nil {
		return repository.confirmRecoveredServingActivation(ctx, ref, revision, actor, session,
			startedRevision, startedEvidence, observed, scopeSHA256, rows[0], rows[1], at)
	}
	scope, err := repository.ReadInterruptedPostgresReplicationServingStart(ctx, ref, revision, actor, at)
	if err != nil {
		return 0, zero, err
	}
	if scope.ObservationRevision != startedRevision || scope.ObservationEvidence != startedEvidence ||
		observed.ObservedAt.Before(scope.Create.Storage.Shutdown.Promotion.WriterFence.Forward.Deadline) ||
		observed.ObservedAt.Before(scope.Create.Storage.Shutdown.Promotion.WriterFence.Forward.Deadline) ||
		!validRecoveredServingActivationReadback(scope.Grant, scope.Create.Storage.Shutdown.Observation,
			scope.Observation, observed, scope.ObservationRecordedAt, at) {
		return 0, zero, invalidPostgresReplicationEnableCandidate()
	}
	loaded, err := repository.load(ctx, ref, revision)
	if err != nil {
		return 0, zero, err
	}
	return repository.commitRecoveredServingActivation(
		ctx,
		ref,
		loaded,
		actor,
		session,
		scope,
		observed,
		scopeSHA256,
		at,
	)
}

func validRecoveredServingActivationReadback(
	grant executionplan.PostgresReplicationServingStartGrant,
	shutdown change.PostgresReplicationPrivateShutdownObservation,
	started, observed executionplan.PostgresReplicationServingStarted,
	startedRecordedAt, at time.Time,
) bool {
	if observed.Validate(grant, shutdown) != nil ||
		observed.ObservedAt.Before(grant.ExpiresAt) ||
		!freshPostgresReplicationStandbyObservation(observed.ObservedAt, started.ObservedAt, at) ||
		observed.ObservedAt.Before(startedRecordedAt) || observed.Identity.SystemID != started.Identity.SystemID ||
		observed.Identity.Timeline != started.Identity.Timeline {
		return false
	}
	position, err := postgres16protocol.ParseWALLSN(observed.Identity.FlushLSN)
	minimum, floorErr := postgres16protocol.ParseWALLSN(started.Identity.FlushLSN)
	started.ObservedAt = observed.ObservedAt
	started.Identity.FlushLSN = observed.Identity.FlushLSN
	return err == nil && floorErr == nil && position >= minimum && started == observed
}

func (repository *Repository) commitRecoveredServingActivation(ctx context.Context, ref AttemptRef, loaded snapshot,
	actor workexecution.Identity, session []keyvalue.Condition, scope InterruptedPostgresReplicationServingStart,
	observed executionplan.PostgresReplicationServingStarted, scopeSHA256 string, at time.Time,
) (int64, change.Receipt, error) {
	var zero change.Receipt
	shutdown := scope.Create.Storage.Shutdown
	promotion := shutdown.Promotion
	basis := postgresReplicationActivationBasis{
		EnableRevision: promotion.EnableRevision, PromotionRevision: promotion.ObservationRevision,
		ShutdownRevision: shutdown.ObservationRevision, StorageRevision: scope.Create.Storage.ObservationRevision,
		CreatedRevision: scope.Create.ObservationRevision, StartRevision: scope.Grant.Revision, StartedRevision: scope.ObservationRevision,
	}
	generation, err := scope.Grant.Created.Candidate.Generation()
	if err != nil {
		return 0, zero, err
	}
	receipt := change.Receipt{Effect: scope.Grant.Effect, Observed: generation, Proof: scope.ObservationEvidence}
	history, historyGuards, err := repository.readRecoveredActivationHistory(ctx, ref, loaded.view.Work.ReadRevision,
		basis, receipt.Effect.Plan)
	if err != nil {
		return 0, zero, err
	}
	saved := storedPostgresReplicationEnableCandidate{Attempt: ref, Basis: basis, Receipt: receipt,
		EnableRecordedAt: promotion.EnableRecordedAt,
		Recovery: &storedPostgresReplicationRecoveredActivation{
			Actor: actor, ExecutorRevision: loaded.view.ExecutorRevision,
			ScopeSHA256: scopeSHA256, Observed: observed, RecordedAt: at, History: history,
		},
	}
	transaction, err := prepareRecoveredServingActivationTransition(loaded, saved, at)
	if err != nil {
		return 0, zero, err
	}
	defer keyvalue.ClearMutationValues(transaction.Mutations)
	transaction.Conditions, err = joinPostgresCredentialReadConditionsWithin(
		keyvalue.MaximumDirectPostgresRestoreOperationsPerArm,
		transaction.Conditions, scope.Conditions, historyGuards, session)
	if err != nil {
		return 0, zero, err
	}
	committed, err := repository.commitPostgresServingPublication(ctx, transaction, nil)
	keyvalue.ClearValues(committed.FailureReads)
	if err != nil {
		return 0, zero, err
	}
	if !committed.Succeeded || committed.Revision <= scope.ObservationRevision {
		return 0, zero, invalidPostgresReplicationEnableCandidate()
	}
	return committed.Revision, receipt, nil
}

func prepareRecoveredServingActivationTransition(loaded snapshot, saved storedPostgresReplicationEnableCandidate,
	at time.Time,
) (workqueue.Change, error) {
	next, err := loaded.state.Cutover.Acknowledge(loaded.state.Plan, saved.Receipt)
	if err != nil {
		return workqueue.Change{}, err
	}
	ref := saved.Attempt
	raw, err := encode(receiptKind, storedReceipt{Attempt: ref,
		Report: Report{Receipt: saved.Receipt, GrantRevision: saved.Basis.EnableRevision}})
	if err != nil {
		return workqueue.Change{}, err
	}
	defer clear(raw)
	index, err := encode(postgresReplicationEnableCandidateKind, saved)
	if err != nil {
		return workqueue.Change{}, err
	}
	loaded.state.Cutover = next
	transaction, err := loaded.prepareTransition(
		saved.Receipt.Effect,
		ReceiptKey(ref.WorkID, 4),
		raw,
		8,
		at,
		loaded.guards(ref),
	)
	if err != nil {
		clear(index)
		return workqueue.Change{}, err
	}
	transaction.Mutations = append(
		transaction.Mutations,
		keyvalue.Mutation{
			Type:  keyvalue.MutationPut,
			Key:   postgresReplicationEnableCandidateKey(ref.WorkID),
			Value: index,
		},
	)
	return transaction, nil
}
