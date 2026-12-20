package backingchange

import (
	"context"
	"time"

	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

type PreparedInterruptedPostgresReplicationServingStart struct {
	Change         workqueue.Change
	Grant          executionplan.PostgresReplicationServingStartGrant
	Evidence       workexecution.Input
	ReplayRevision int64
	seal           interruptedPostgresReplicationEffectSeal
	sealedGrant    executionplan.PostgresReplicationServingStartGrant
}

type PreparedInterruptedPostgresReplicationServingStarted struct {
	Change         workqueue.Change
	Observation    executionplan.PostgresReplicationServingStarted
	Evidence       workexecution.Input
	ReplayRevision int64
	seal           interruptedPostgresReplicationEffectSeal
	sealedProof    executionplan.PostgresReplicationServingStarted
}

// PrepareInterruptedPostgresReplicationServingStart binds one Start
// for the exact dormant container. An existing grant only reopens.
func (repository *Repository) PrepareInterruptedPostgresReplicationServingStart(ctx context.Context,
	ref AttemptRef, revision int64, actor workexecution.Identity, admit bool, scopeSHA256 string, at time.Time,
) (PreparedInterruptedPostgresReplicationServingStart, error) {
	var zero PreparedInterruptedPostgresReplicationServingStart
	scope, err := repository.ReadInterruptedPostgresReplicationServingStart(ctx, ref, revision, actor, at)
	if err != nil {
		return zero, err
	}
	key := postgresReplicationServingStartKey(ref.WorkID)
	result := PreparedInterruptedPostgresReplicationServingStart{
		Change:         workqueue.Change{Conditions: scope.Conditions},
		Grant:          scope.Grant,
		Evidence:       scope.GrantEvidence,
		ReplayRevision: scope.Grant.Revision,
	}
	if scope.Grant.Revision > 0 {
		if admit &&
			(scope.GrantActor != actor || scope.GrantScopeSHA256 != scopeSHA256 || !validPostgresReplicationProtectedSetupDigest(scopeSHA256)) {
			return zero, invalidPostgresReplicationServingStart()
		}
	} else if admit {
		if err := repository.prepareNewInterruptedServingStart(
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
		scope.Create.ObservationRevision,
		result.ReplayRevision,
	)
	return result, nil
}

func (repository *Repository) prepareNewInterruptedServingStart(ctx context.Context, ref AttemptRef, revision int64,
	scope InterruptedPostgresReplicationServingStart, scopeSHA256 string, at time.Time,
	result *PreparedInterruptedPostgresReplicationServingStart,
) error {
	if !validPostgresReplicationProtectedSetupDigest(scopeSHA256) {
		return invalidPostgresReplicationServingStart()
	}
	loaded, err := repository.load(ctx, ref, revision)
	if err != nil {
		return err
	}
	if loaded.view.Work.Task.Task.Stop != nil || loaded.view.Work.Item.Item.ForwardRevoked {
		return invalidPostgresReplicationServingStart()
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
	create := scope.Create
	expires := at.Add(executionplan.PostgresReplicationServingStartWindow)
	raw, err := encode(postgresReplicationServingStartKind, storedPostgresReplicationServingStart{
		Attempt:         ref,
		CreatedRevision: create.ObservationRevision,
		CreatedEvidence: create.ObservationEvidence,
		AdmittedAt:      at,
		ExpiresAt:       expires,
		Recovery: &storedPostgresReplicationEffectRecovery{
			Actor:            create.Storage.Shutdown.Promotion.WriterFence.Replacement,
			ExecutorRevision: loaded.view.ExecutorRevision,
			ScopeSHA256:      scopeSHA256,
		},
	})
	if err != nil {
		return err
	}
	result.Grant = executionplan.PostgresReplicationServingStartGrant{
		Effect:          create.Storage.Shutdown.Promotion.Enable,
		Created:         create.Observation,
		CreatedEvidence: create.ObservationEvidence,
		CreatedRevision: create.ObservationRevision,
		AdmittedAt:      at,
		ExpiresAt:       expires,
	}
	result.Evidence = evidence(raw, create.Storage.Shutdown.Promotion.Stage.Plan)
	result.Change.Mutations = []keyvalue.Mutation{
		{Type: keyvalue.MutationPut, Key: postgresReplicationServingStartKey(ref.WorkID), Value: raw},
	}
	return nil
}

// PrepareInterruptedPostgresReplicationServingStarted records the
// exact started container without advancing EnableCandidate.
func (repository *Repository) PrepareInterruptedPostgresReplicationServingStarted(
	ctx context.Context,
	ref AttemptRef,
	revision int64,
	actor workexecution.Identity,
	request executionplan.PostgresReplicationServingStarted,
	scopeSHA256 string,
	at time.Time,
) (PreparedInterruptedPostgresReplicationServingStarted, error) {
	var zero PreparedInterruptedPostgresReplicationServingStarted
	scope, err := repository.ReadInterruptedPostgresReplicationServingStart(ctx, ref, revision, actor, at)
	if err != nil {
		return zero, err
	}
	if scope.Grant.Revision <= scope.Create.ObservationRevision ||
		!validPostgresReplicationProtectedSetupDigest(scopeSHA256) {
		return zero, invalidPostgresReplicationServingStart()
	}
	proof, err := scope.servingStartedReference(request)
	if err != nil {
		return zero, err
	}
	key := postgresReplicationServingStartedKey(ref.WorkID)
	result := PreparedInterruptedPostgresReplicationServingStarted{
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
			return zero, invalidPostgresReplicationServingStart()
		}
	} else {
		fence := scope.Create.Storage.Shutdown.Promotion.WriterFence
		if !freshPostgresReplicationStandbyObservation(request.ObservedAt, fence.Forward.Deadline, at) ||
			at.Sub(request.ObservedAt) > postgresReplicationWriterFencePreflightAge {
			return zero, invalidPostgresReplicationServingStart()
		}
		raw, err := encode(
			postgresReplicationServingStartedKind,
			storedPostgresReplicationServingStarted{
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

func (repository *Repository) CommitInterruptedPostgresReplicationServingStart(ctx context.Context,
	prepared PreparedInterruptedPostgresReplicationServingStart, session []keyvalue.Condition,
) (int64, error) {
	defer keyvalue.ClearMutationValues(prepared.Change.Mutations)
	if prepared.Grant != prepared.sealedGrant || prepared.Evidence != prepared.seal.proof ||
		prepared.ReplayRevision != prepared.seal.replay {
		return 0, invalidPostgresReplicationServingStart()
	}
	return repository.commitInterruptedPostgresReplicationEffect(ctx, prepared.Change, prepared.seal, session,
		invalidPostgresReplicationServingStart)
}

func (repository *Repository) CommitInterruptedPostgresReplicationServingStarted(ctx context.Context,
	prepared PreparedInterruptedPostgresReplicationServingStarted, session []keyvalue.Condition,
) (int64, error) {
	defer keyvalue.ClearMutationValues(prepared.Change.Mutations)
	if prepared.Observation != prepared.sealedProof || prepared.Evidence != prepared.seal.proof ||
		prepared.ReplayRevision != prepared.seal.replay {
		return 0, invalidPostgresReplicationServingStart()
	}
	return repository.commitInterruptedPostgresReplicationEffect(
		ctx,
		prepared.Change,
		prepared.seal,
		session,
		invalidPostgresReplicationServingStart,
	)
}
