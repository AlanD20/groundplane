package backingchange

import (
	"context"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

type PreparedInterruptedPostgresReplicationPrivateShutdown struct {
	Change         workqueue.Change
	Grant          change.PostgresReplicationPrivateShutdownGrant
	Evidence       workexecution.Input
	ReplayRevision int64
	seal           interruptedPostgresReplicationEffectSeal
	sealedGrant    change.PostgresReplicationPrivateShutdownGrant
}

type PreparedInterruptedPostgresReplicationPrivateShutdownObservation struct {
	Change         workqueue.Change
	Observation    change.PostgresReplicationPrivateShutdownObservation
	Evidence       workexecution.Input
	ReplayRevision int64
	seal           interruptedPostgresReplicationEffectSeal
	sealedProof    change.PostgresReplicationPrivateShutdownObservation
}

// PrepareInterruptedPostgresReplicationPrivateShutdown binds one shutdown
// signal to the accepted promoted timeline. An existing grant only reopens.
func (repository *Repository) PrepareInterruptedPostgresReplicationPrivateShutdown(ctx context.Context,
	ref AttemptRef, revision int64, actor workexecution.Identity, admit bool, scopeSHA256 string, at time.Time,
) (PreparedInterruptedPostgresReplicationPrivateShutdown, error) {
	var zero PreparedInterruptedPostgresReplicationPrivateShutdown
	scope, err := repository.ReadInterruptedPostgresReplicationPrivateShutdown(ctx, ref, revision, actor, at)
	if err != nil {
		return zero, err
	}
	key := postgresReplicationPrivateShutdownKey(ref.WorkID)
	result := PreparedInterruptedPostgresReplicationPrivateShutdown{
		Change:         workqueue.Change{Conditions: scope.Conditions},
		Grant:          scope.Grant,
		Evidence:       scope.GrantEvidence,
		ReplayRevision: scope.Grant.Revision,
	}
	if scope.Grant.Revision > 0 {
		if admit &&
			(scope.GrantActor != actor || scope.GrantScopeSHA256 != scopeSHA256 || !validPostgresReplicationProtectedSetupDigest(scopeSHA256)) {
			return zero, invalidPostgresReplicationPrivateShutdown()
		}
	} else if admit {
		if err := repository.prepareNewInterruptedShutdown(
			ctx,
			ref,
			revision,
			scope,
			scopeSHA256,
			at,
			&result,
		); err != nil {
			return zero, err
		}
	}
	result.sealedGrant = result.Grant
	result.seal = sealInterruptedPostgresReplicationEffect(
		result.Change,
		key,
		result.Evidence,
		scope.Promotion.ObservationRevision,
		result.ReplayRevision,
	)
	return result, nil
}

func (repository *Repository) prepareNewInterruptedShutdown(ctx context.Context, ref AttemptRef, revision int64,
	scope InterruptedPostgresReplicationPrivateShutdown, scopeSHA256 string, at time.Time,
	result *PreparedInterruptedPostgresReplicationPrivateShutdown,
) error {
	if !validPostgresReplicationProtectedSetupDigest(scopeSHA256) {
		return invalidPostgresReplicationPrivateShutdown()
	}
	loaded, err := repository.load(ctx, ref, revision)
	if err != nil {
		return err
	}
	if loaded.view.Work.Task.Task.Stop != nil || loaded.view.Work.Item.Item.ForwardRevoked {
		return invalidPostgresReplicationPrivateShutdown()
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
	promotion := scope.Promotion
	expires := at.Add(change.PostgresReplicationPrivateShutdownWindow)
	raw, err := encode(postgresReplicationPrivateShutdownKind, storedPostgresReplicationPrivateShutdown{
		Attempt:           ref,
		PromotionRevision: promotion.ObservationRevision,
		PromotionEvidence: promotion.ObservationEvidence,
		AdmittedAt:        at,
		ExpiresAt:         expires,
		Recovery: &storedPostgresReplicationEffectRecovery{Actor: promotion.WriterFence.Replacement,
			ExecutorRevision: loaded.view.ExecutorRevision, ScopeSHA256: scopeSHA256},
	})
	if err != nil {
		return err
	}
	result.Grant = change.PostgresReplicationPrivateShutdownGrant{Promotion: promotion.Observation,
		PromotionRevision: promotion.ObservationRevision, AdmittedAt: at, ExpiresAt: expires}
	result.Evidence = evidence(raw, promotion.Stage.Plan)
	result.Change.Mutations = []keyvalue.Mutation{
		{Type: keyvalue.MutationPut, Key: postgresReplicationPrivateShutdownKey(ref.WorkID), Value: raw},
	}
	return nil
}

// PrepareInterruptedPostgresReplicationPrivateShutdownObservation records the
// clean exit and control-file checkpoint without changing storage custody.
func (repository *Repository) PrepareInterruptedPostgresReplicationPrivateShutdownObservation(
	ctx context.Context,
	ref AttemptRef,
	revision int64,
	actor workexecution.Identity,
	request change.PostgresReplicationPrivateShutdownObservation,
	scopeSHA256 string,
	at time.Time,
) (PreparedInterruptedPostgresReplicationPrivateShutdownObservation, error) {
	var zero PreparedInterruptedPostgresReplicationPrivateShutdownObservation
	scope, err := repository.ReadInterruptedPostgresReplicationPrivateShutdown(ctx, ref, revision, actor, at)
	if err != nil {
		return zero, err
	}
	if scope.Grant.Revision <= scope.Promotion.ObservationRevision ||
		!validPostgresReplicationProtectedSetupDigest(scopeSHA256) {
		return zero, invalidPostgresReplicationPrivateShutdown()
	}
	proof, err := request.Reference(scope.Grant)
	if err != nil {
		return zero, err
	}
	key := postgresReplicationPrivateShutdownObservationKey(ref.WorkID)
	result := PreparedInterruptedPostgresReplicationPrivateShutdownObservation{
		Change:         workqueue.Change{Conditions: scope.Conditions},
		Observation:    request,
		Evidence:       proof,
		ReplayRevision: scope.ObservationRevision,
	}
	if scope.ObservationRevision > 0 {
		if request != scope.Observation || scope.observationRecovery == nil ||
			scope.observationRecovery.Actor != actor ||
			scope.observationRecovery.ScopeSHA256 != scopeSHA256 ||
			proof != scope.ObservationEvidence {
			return zero, invalidPostgresReplicationPrivateShutdown()
		}
	} else {
		fence := scope.Promotion.WriterFence
		if !freshPostgresReplicationStandbyObservation(request.ObservedAt, fence.Forward.Deadline, at) ||
			at.Sub(request.ObservedAt) > postgresReplicationWriterFencePreflightAge {
			return zero, invalidPostgresReplicationPrivateShutdown()
		}
		raw, err := encode(
			postgresReplicationPrivateShutdownObservationKind,
			storedPostgresReplicationPrivateShutdownObservation{
				Attempt:     ref,
				Observation: request,
				RecordedAt:  at,
				Recovery: &storedPostgresReplicationEffectRecovery{
					Actor:            actor,
					ExecutorRevision: fence.executorRevision,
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
	result.seal = sealInterruptedPostgresReplicationEffect(
		result.Change,
		key,
		result.Evidence,
		scope.Grant.Revision,
		result.ReplayRevision,
	)
	return result, nil
}

func (repository *Repository) CommitInterruptedPostgresReplicationPrivateShutdown(ctx context.Context,
	prepared PreparedInterruptedPostgresReplicationPrivateShutdown, session []keyvalue.Condition,
) (int64, error) {
	defer keyvalue.ClearMutationValues(prepared.Change.Mutations)
	if prepared.Grant != prepared.sealedGrant || prepared.Evidence != prepared.seal.proof ||
		prepared.ReplayRevision != prepared.seal.replay {
		return 0, invalidPostgresReplicationPrivateShutdown()
	}
	return repository.commitInterruptedPostgresReplicationEffect(ctx, prepared.Change, prepared.seal, session,
		invalidPostgresReplicationPrivateShutdown)
}

func (repository *Repository) CommitInterruptedPostgresReplicationPrivateShutdownObservation(ctx context.Context,
	prepared PreparedInterruptedPostgresReplicationPrivateShutdownObservation, session []keyvalue.Condition,
) (int64, error) {
	defer keyvalue.ClearMutationValues(prepared.Change.Mutations)
	if prepared.Observation != prepared.sealedProof || prepared.Evidence != prepared.seal.proof ||
		prepared.ReplayRevision != prepared.seal.replay {
		return 0, invalidPostgresReplicationPrivateShutdown()
	}
	return repository.commitInterruptedPostgresReplicationEffect(
		ctx,
		prepared.Change,
		prepared.seal,
		session,
		invalidPostgresReplicationPrivateShutdown,
	)
}
