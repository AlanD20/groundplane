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

type PreparedInterruptedPostgresReplicationPrivatePromotion struct {
	Change         workqueue.Change
	Grant          change.PostgresReplicationPrivatePromotionGrant
	Evidence       workexecution.Input
	ReplayRevision int64
	seal           interruptedPostgresReplicationEffectSeal
	sealedGrant    change.PostgresReplicationPrivatePromotionGrant
}

type PreparedInterruptedPostgresReplicationPrivatePromotionObservation struct {
	Change         workqueue.Change
	Observation    change.PostgresReplicationPrivatePromotionObservation
	Evidence       workexecution.Input
	ReplayRevision int64
	seal           interruptedPostgresReplicationEffectSeal
	sealedProof    change.PostgresReplicationPrivatePromotionObservation
}

type interruptedPostgresReplicationEffectSeal struct {
	key     string
	guards  []keyvalue.Condition
	proof   workexecution.Input
	input   workexecution.Input
	minimum int64
	replay  int64
}

// ConfirmInterruptedPostgresReplicationPrivatePromotionDelivery fences the
// private standby probe, including absent or already consumed promotion.
func (repository *Repository) ConfirmInterruptedPostgresReplicationPrivatePromotionDelivery(ctx context.Context,
	scope InterruptedPostgresReplicationPrivatePromotion, session []keyvalue.Condition,
) error {
	workID := scope.WriterFence.Forward.WorkItemID
	if scope.ObservationRevision != 0 || scope.Intent.Validate() != nil ||
		!slices.Equal(scope.Conditions, scope.deliveryGuards) ||
		!slices.Contains(
			scope.deliveryGuards,
			keyvalue.Condition{Key: postgresReplicationPrivatePromotionKey(workID), ModRevision: scope.Grant.Revision},
		) ||
		!slices.Contains(
			scope.deliveryGuards,
			keyvalue.Condition{Key: postgresReplicationPrivatePromotionObservationKey(workID)},
		) {
		return invalidPostgresReplicationPrivatePromotion()
	}
	guards, err := joinPostgresCredentialReadConditionsWithin(
		keyvalue.MaximumDirectPostgresRestoreOperationsPerArm,
		scope.Conditions,
		session,
	)
	if err != nil {
		return err
	}
	return repository.confirmGrantReplay(ctx, guards, keyvalue.MaximumDirectPostgresRestoreOperationsPerArm)
}

// PrepareInterruptedPostgresReplicationPrivatePromotion grants at most one
// physical promotion. An existing grant, expired or active, only reopens.
func (repository *Repository) PrepareInterruptedPostgresReplicationPrivatePromotion(
	ctx context.Context,
	ref AttemptRef,
	revision int64,
	actor workexecution.Identity,
	request *change.PostgresReplicationPrivatePromotionPreflight,
	scopeSHA256 string,
	at time.Time,
) (PreparedInterruptedPostgresReplicationPrivatePromotion, error) {
	var zero PreparedInterruptedPostgresReplicationPrivatePromotion
	scope, err := repository.ReadInterruptedPostgresReplicationPrivatePromotion(ctx, ref, revision, actor, at)
	if err != nil {
		return zero, err
	}
	key := postgresReplicationPrivatePromotionKey(ref.WorkID)
	result := PreparedInterruptedPostgresReplicationPrivatePromotion{
		Change:         workqueue.Change{Conditions: scope.Conditions},
		Grant:          scope.Grant,
		Evidence:       scope.GrantEvidence,
		ReplayRevision: scope.Grant.Revision,
	}
	if scope.Grant.Revision > 0 {
		if request != nil && (*request != scope.Grant.Preflight || scope.grantRecovery == nil ||
			scope.grantRecovery.Actor != actor || scope.grantRecovery.ScopeSHA256 != scopeSHA256) {
			return zero, invalidPostgresReplicationPrivatePromotion()
		}
	} else if request != nil {
		if err := repository.prepareNewInterruptedPromotion(
			ctx,
			ref,
			revision,
			scope,
			request,
			scopeSHA256,
			at,
			&result,
		); err != nil {
			return zero, err
		}
	}
	result.sealedGrant = result.Grant
	result.seal = sealInterruptedPostgresReplicationEffect(result.Change, key, result.Evidence,
		scope.EnableRevision, result.ReplayRevision)
	return result, nil
}

func (repository *Repository) prepareNewInterruptedPromotion(ctx context.Context, ref AttemptRef, revision int64,
	scope InterruptedPostgresReplicationPrivatePromotion, request *change.PostgresReplicationPrivatePromotionPreflight,
	scopeSHA256 string, at time.Time, result *PreparedInterruptedPostgresReplicationPrivatePromotion,
) error {
	if !validPostgresReplicationProtectedSetupDigest(scopeSHA256) ||
		!validPostgresReplicationPrivatePromotionPreflight(*request, scope.Intent, scope.EnableRecordedAt, at) ||
		request.ObservedAt.Before(scope.WriterFence.Forward.Deadline) || !scope.continuesPromotionReplay(*request) {
		return invalidPostgresReplicationPrivatePromotion()
	}
	loaded, err := repository.load(ctx, ref, revision)
	if err != nil {
		return err
	}
	if loaded.view.Work.Task.Task.Stop != nil || loaded.view.Work.Item.Item.ForwardRevoked {
		return invalidPostgresReplicationPrivatePromotion()
	}
	guards, err := repository.requirePostgresReplicationProtectedSetupAbsenceWithin(
		ctx,
		revision,
		keyvalue.MaximumDirectPostgresRestoreOperationsPerArm,
		result.Change.Conditions,
		workqueue.HostForwardFenceKey(ref.Executor.HostID),
	)
	if err != nil {
		return err
	}
	result.Change.Conditions = guards
	expires := at.Add(change.PostgresReplicationPrivatePromotionWindow)
	raw, err := encode(postgresReplicationPrivatePromotionKind, storedPostgresReplicationPrivatePromotion{
		Attempt: ref, Preflight: *request, AdmittedAt: at, ExpiresAt: expires,
		Recovery: &storedPostgresReplicationEffectRecovery{Actor: scope.WriterFence.Replacement,
			ExecutorRevision: loaded.view.ExecutorRevision, ScopeSHA256: scopeSHA256},
	})
	if err != nil {
		return err
	}
	result.Grant = change.PostgresReplicationPrivatePromotionGrant{
		Preflight:  *request,
		AdmittedAt: at,
		ExpiresAt:  expires,
	}
	result.Evidence = evidence(raw, scope.Stage.Plan)
	result.Change.Mutations = []keyvalue.Mutation{
		{Type: keyvalue.MutationPut, Key: postgresReplicationPrivatePromotionKey(ref.WorkID), Value: raw},
	}
	return nil
}

// PrepareInterruptedPostgresReplicationPrivatePromotionObservation records a
// proved private timeline while leaving EnableCandidate pending.
func (repository *Repository) PrepareInterruptedPostgresReplicationPrivatePromotionObservation(
	ctx context.Context,
	ref AttemptRef,
	revision int64,
	actor workexecution.Identity,
	request change.PostgresReplicationPrivatePromotionObservation,
	scopeSHA256 string,
	at time.Time,
) (PreparedInterruptedPostgresReplicationPrivatePromotionObservation, error) {
	var zero PreparedInterruptedPostgresReplicationPrivatePromotionObservation
	scope, err := repository.ReadInterruptedPostgresReplicationPrivatePromotion(ctx, ref, revision, actor, at)
	if err != nil {
		return zero, err
	}
	if scope.Grant.Revision <= scope.EnableRevision || !validPostgresReplicationProtectedSetupDigest(scopeSHA256) ||
		request.Validate(scope.Grant) != nil {
		return zero, invalidPostgresReplicationPrivatePromotion()
	}
	key := postgresReplicationPrivatePromotionObservationKey(ref.WorkID)
	result := PreparedInterruptedPostgresReplicationPrivatePromotionObservation{
		Change:         workqueue.Change{Conditions: scope.Conditions},
		Observation:    request,
		ReplayRevision: scope.ObservationRevision,
	}
	if scope.ObservationRevision > 0 {
		if request != scope.Observation || scope.observationRecovery == nil ||
			scope.observationRecovery.Actor != actor ||
			scope.observationRecovery.ScopeSHA256 != scopeSHA256 {
			return zero, invalidPostgresReplicationPrivatePromotion()
		}
		result.Evidence = scope.ObservationEvidence
	} else {
		if !freshPostgresReplicationStandbyObservation(request.ObservedAt, scope.WriterFence.Forward.Deadline, at) ||
			at.Sub(request.ObservedAt) > postgresReplicationWriterFencePreflightAge {
			return zero, invalidPostgresReplicationPrivatePromotion()
		}
		result.Evidence, err = request.Reference()
		if err != nil {
			return zero, err
		}
		raw, err := encode(
			postgresReplicationPrivatePromotionObservationKind,
			storedPostgresReplicationPrivatePromotionObservation{
				Attempt:     ref,
				Observation: request,
				RecordedAt:  at,
				Recovery: &storedPostgresReplicationEffectRecovery{
					Actor:            actor,
					ExecutorRevision: scope.WriterFence.executorRevision,
					ScopeSHA256:      scopeSHA256,
				},
			},
		)
		if err != nil {
			return zero, err
		}
		result.Change.Mutations = []keyvalue.Mutation{{Type: keyvalue.MutationPut, Key: key, Value: raw}}
	}
	result.sealedProof = result.Observation
	result.seal = sealInterruptedPostgresReplicationEffect(result.Change, key, result.Evidence,
		scope.Grant.Revision, result.ReplayRevision)
	return result, nil
}

func sealInterruptedPostgresReplicationEffect(prepared workqueue.Change, key string, proof workexecution.Input,
	minimum, replay int64,
) interruptedPostgresReplicationEffectSeal {
	seal := interruptedPostgresReplicationEffectSeal{
		key:     key,
		guards:  slices.Clone(prepared.Conditions),
		proof:   proof,
		minimum: minimum,
		replay:  replay,
	}
	if len(prepared.Mutations) == 1 {
		seal.input = evidence(prepared.Mutations[0].Value, proof)
	}
	return seal
}

// CommitInterruptedPostgresReplicationPrivatePromotion seals only the original
// one-use physical grant or a read-only replay under the exact Agent session.
func (repository *Repository) CommitInterruptedPostgresReplicationPrivatePromotion(ctx context.Context,
	prepared PreparedInterruptedPostgresReplicationPrivatePromotion, session []keyvalue.Condition,
) (int64, error) {
	defer keyvalue.ClearMutationValues(prepared.Change.Mutations)
	if prepared.Grant != prepared.sealedGrant || prepared.Evidence != prepared.seal.proof ||
		prepared.ReplayRevision != prepared.seal.replay {
		return 0, invalidPostgresReplicationPrivatePromotion()
	}
	return repository.commitInterruptedPostgresReplicationEffect(
		ctx,
		prepared.Change,
		prepared.seal,
		session,
		invalidPostgresReplicationPrivatePromotion,
	)
}

// CommitInterruptedPostgresReplicationPrivatePromotionObservation seals only
// the private promotion readback, retaining all ownership and later guards.
func (repository *Repository) CommitInterruptedPostgresReplicationPrivatePromotionObservation(ctx context.Context,
	prepared PreparedInterruptedPostgresReplicationPrivatePromotionObservation, session []keyvalue.Condition,
) (int64, error) {
	defer keyvalue.ClearMutationValues(prepared.Change.Mutations)
	if prepared.Observation != prepared.sealedProof || prepared.Evidence != prepared.seal.proof ||
		prepared.ReplayRevision != prepared.seal.replay {
		return 0, invalidPostgresReplicationPrivatePromotion()
	}
	return repository.commitInterruptedPostgresReplicationEffect(
		ctx,
		prepared.Change,
		prepared.seal,
		session,
		invalidPostgresReplicationPrivatePromotion,
	)
}

func (repository *Repository) commitInterruptedPostgresReplicationEffect(ctx context.Context, prepared workqueue.Change,
	seal interruptedPostgresReplicationEffectSeal, session []keyvalue.Condition, invalid func() error,
) (int64, error) {
	if seal.key == "" || seal.minimum <= 0 || seal.proof.Validate() != nil ||
		!slices.Equal(prepared.Conditions, seal.guards) ||
		!slices.Contains(seal.guards, keyvalue.Condition{Key: seal.key, ModRevision: seal.replay}) {
		return 0, invalid()
	}
	guards, err := joinPostgresCredentialReadConditionsWithin(
		keyvalue.MaximumDirectPostgresRestoreOperationsPerArm,
		prepared.Conditions,
		session,
	)
	if err != nil {
		return 0, err
	}
	if seal.replay > 0 {
		if seal.replay <= seal.minimum || len(prepared.Mutations) != 0 {
			return 0, invalid()
		}
		if err := repository.confirmGrantReplay(
			ctx,
			guards,
			keyvalue.MaximumDirectPostgresRestoreOperationsPerArm,
		); err != nil {
			return 0, err
		}
		return seal.replay, nil
	}
	if len(prepared.Mutations) != 1 {
		return 0, invalid()
	}
	mutation := prepared.Mutations[0]
	if mutation.Type != keyvalue.MutationPut || mutation.Prefix || mutation.Key != seal.key ||
		evidence(mutation.Value, seal.proof) != seal.input {
		return 0, invalid()
	}
	prepared.Conditions = guards
	result, err := repository.commitPostgresServingPublication(ctx, prepared, nil)
	keyvalue.ClearValues(result.FailureReads)
	if err != nil {
		return 0, err
	}
	if !result.Succeeded || result.Revision <= seal.minimum {
		return 0, invalid()
	}
	return result.Revision, nil
}
