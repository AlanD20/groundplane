package backingchange

import (
	"context"
	"time"

	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

type PreparedInterruptedPostgresReplicationServingCreate struct {
	Change         workqueue.Change
	Grant          executionplan.PostgresReplicationServingCreateGrant
	Evidence       workexecution.Input
	ReplayRevision int64
	seal           interruptedPostgresReplicationEffectSeal
	sealedGrant    executionplan.PostgresReplicationServingCreateGrant
}

type PreparedInterruptedPostgresReplicationServingCreated struct {
	Change         workqueue.Change
	Observation    executionplan.PostgresReplicationServingCreated
	Evidence       workexecution.Input
	ReplayRevision int64
	seal           interruptedPostgresReplicationEffectSeal
	sealedProof    executionplan.PostgresReplicationServingCreated
}

// PrepareInterruptedPostgresReplicationServingCreate binds one Create
// for the exact adopted inode and approved candidate runtime. An existing grant only reopens.
func (repository *Repository) PrepareInterruptedPostgresReplicationServingCreate(ctx context.Context,
	ref AttemptRef, revision int64, actor workexecution.Identity, admit bool, scopeSHA256 string, at time.Time,
) (PreparedInterruptedPostgresReplicationServingCreate, error) {
	var zero PreparedInterruptedPostgresReplicationServingCreate
	scope, err := repository.ReadInterruptedPostgresReplicationServingCreate(ctx, ref, revision, actor, at)
	if err != nil {
		return zero, err
	}
	key := postgresReplicationServingCreateKey(ref.WorkID)
	result := PreparedInterruptedPostgresReplicationServingCreate{
		Change:         workqueue.Change{Conditions: scope.Conditions},
		Grant:          scope.Grant,
		Evidence:       scope.GrantEvidence,
		ReplayRevision: scope.Grant.Revision,
	}
	if scope.Grant.Revision > 0 {
		if admit &&
			(scope.GrantActor != actor || scope.GrantScopeSHA256 != scopeSHA256 || !validPostgresReplicationProtectedSetupDigest(scopeSHA256)) {
			return zero, invalidPostgresReplicationServingCreate()
		}
	} else if admit {
		if err := repository.prepareNewInterruptedServingCreate(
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
		scope.Storage.ObservationRevision,
		result.ReplayRevision,
	)
	return result, nil
}

func (repository *Repository) prepareNewInterruptedServingCreate(ctx context.Context, ref AttemptRef, revision int64,
	scope InterruptedPostgresReplicationServingCreate, scopeSHA256 string, at time.Time,
	result *PreparedInterruptedPostgresReplicationServingCreate,
) error {
	if !validPostgresReplicationProtectedSetupDigest(scopeSHA256) {
		return invalidPostgresReplicationServingCreate()
	}
	loaded, err := repository.load(ctx, ref, revision)
	if err != nil {
		return err
	}
	if loaded.view.Work.Task.Task.Stop != nil || loaded.view.Work.Item.Item.ForwardRevoked {
		return invalidPostgresReplicationServingCreate()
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
	storage := scope.Storage
	expires := at.Add(executionplan.PostgresReplicationServingCreateWindow)
	raw, err := encode(postgresReplicationServingCreateKind, storedPostgresReplicationServingCreate{
		Attempt:         ref,
		StorageRevision: storage.ObservationRevision,
		StorageEvidence: storage.ObservationEvidence,
		AdmittedAt:      at,
		ExpiresAt:       expires,
		Recovery: &storedPostgresReplicationEffectRecovery{Actor: storage.Shutdown.Promotion.WriterFence.Replacement,
			ExecutorRevision: loaded.view.ExecutorRevision, ScopeSHA256: scopeSHA256},
	})
	if err != nil {
		return err
	}
	result.Grant = executionplan.PostgresReplicationServingCreateGrant{
		Effect:          storage.Shutdown.Promotion.Enable,
		StorageEvidence: storage.ObservationEvidence,
		StorageRevision: storage.ObservationRevision,
		AdmittedAt:      at,
		ExpiresAt:       expires,
	}
	result.Evidence = evidence(raw, storage.Shutdown.Promotion.Stage.Plan)
	result.Change.Mutations = []keyvalue.Mutation{
		{Type: keyvalue.MutationPut, Key: postgresReplicationServingCreateKey(ref.WorkID), Value: raw},
	}
	return nil
}

// PrepareInterruptedPostgresReplicationServingCreated records the
// exact dormant container without starting it or advancing EnableCandidate.
func (repository *Repository) PrepareInterruptedPostgresReplicationServingCreated(
	ctx context.Context,
	ref AttemptRef,
	revision int64,
	actor workexecution.Identity,
	request executionplan.PostgresReplicationServingCreated,
	scopeSHA256 string,
	at time.Time,
) (PreparedInterruptedPostgresReplicationServingCreated, error) {
	var zero PreparedInterruptedPostgresReplicationServingCreated
	scope, err := repository.ReadInterruptedPostgresReplicationServingCreate(ctx, ref, revision, actor, at)
	if err != nil {
		return zero, err
	}
	if scope.Grant.Revision <= scope.Storage.ObservationRevision ||
		!validPostgresReplicationProtectedSetupDigest(scopeSHA256) {
		return zero, invalidPostgresReplicationServingCreate()
	}
	proof, err := scope.servingCreatedReference(request)
	if err != nil {
		return zero, err
	}
	key := postgresReplicationServingCreatedKey(ref.WorkID)
	result := PreparedInterruptedPostgresReplicationServingCreated{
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
			return zero, invalidPostgresReplicationServingCreate()
		}
	} else {
		fence := scope.Storage.Shutdown.Promotion.WriterFence
		if !freshPostgresReplicationStandbyObservation(request.ObservedAt, fence.Forward.Deadline, at) ||
			at.Sub(request.ObservedAt) > postgresReplicationWriterFencePreflightAge {
			return zero, invalidPostgresReplicationServingCreate()
		}
		raw, err := encode(
			postgresReplicationServingCreatedKind,
			storedPostgresReplicationServingCreated{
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

func (repository *Repository) CommitInterruptedPostgresReplicationServingCreate(ctx context.Context,
	prepared PreparedInterruptedPostgresReplicationServingCreate, session []keyvalue.Condition,
) (int64, error) {
	defer keyvalue.ClearMutationValues(prepared.Change.Mutations)
	if prepared.Grant != prepared.sealedGrant || prepared.Evidence != prepared.seal.proof ||
		prepared.ReplayRevision != prepared.seal.replay {
		return 0, invalidPostgresReplicationServingCreate()
	}
	return repository.commitInterruptedPostgresReplicationEffect(ctx, prepared.Change, prepared.seal, session,
		invalidPostgresReplicationServingCreate)
}

func (repository *Repository) CommitInterruptedPostgresReplicationServingCreated(ctx context.Context,
	prepared PreparedInterruptedPostgresReplicationServingCreated, session []keyvalue.Condition,
) (int64, error) {
	defer keyvalue.ClearMutationValues(prepared.Change.Mutations)
	if prepared.Observation != prepared.sealedProof || prepared.Evidence != prepared.seal.proof ||
		prepared.ReplayRevision != prepared.seal.replay {
		return 0, invalidPostgresReplicationServingCreate()
	}
	return repository.commitInterruptedPostgresReplicationEffect(
		ctx,
		prepared.Change,
		prepared.seal,
		session,
		invalidPostgresReplicationServingCreate,
	)
}
