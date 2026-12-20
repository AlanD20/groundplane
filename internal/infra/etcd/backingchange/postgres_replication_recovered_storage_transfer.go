package backingchange

import (
	"context"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

type PreparedInterruptedPostgresReplicationStorageTransfer struct {
	Change         workqueue.Change
	Grant          change.PostgresReplicationStorageTransferGrant
	Evidence       workexecution.Input
	ReplayRevision int64
	seal           interruptedPostgresReplicationEffectSeal
	sealedGrant    change.PostgresReplicationStorageTransferGrant
}

type PreparedInterruptedPostgresReplicationStorageTransferObservation struct {
	Change         workqueue.Change
	Observation    change.PostgresReplicationStorageTransferObservation
	Evidence       workexecution.Input
	ReplayRevision int64
	seal           interruptedPostgresReplicationEffectSeal
	sealedProof    change.PostgresReplicationStorageTransferObservation
}

// PrepareInterruptedPostgresReplicationStorageTransfer binds one transfer
// into the reviewed Volume after clean private shutdown. An existing grant only reopens.
func (repository *Repository) PrepareInterruptedPostgresReplicationStorageTransfer(ctx context.Context,
	ref AttemptRef, revision int64, actor workexecution.Identity, admit bool, scopeSHA256 string, at time.Time,
) (PreparedInterruptedPostgresReplicationStorageTransfer, error) {
	var zero PreparedInterruptedPostgresReplicationStorageTransfer
	scope, err := repository.ReadInterruptedPostgresReplicationStorageTransfer(ctx, ref, revision, actor, at)
	if err != nil {
		return zero, err
	}
	key := postgresReplicationStorageTransferKey(ref.WorkID)
	result := PreparedInterruptedPostgresReplicationStorageTransfer{
		Change:         workqueue.Change{Conditions: scope.Conditions},
		Grant:          scope.Grant,
		Evidence:       scope.GrantEvidence,
		ReplayRevision: scope.Grant.Revision,
	}
	if scope.Grant.Revision > 0 {
		if admit &&
			(scope.GrantActor != actor || scope.GrantScopeSHA256 != scopeSHA256 || !validPostgresReplicationProtectedSetupDigest(scopeSHA256)) {
			return zero, invalidPostgresReplicationStorageTransfer()
		}
	} else if admit {
		if err := repository.prepareNewInterruptedStorageTransfer(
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
		scope.Shutdown.ObservationRevision,
		result.ReplayRevision,
	)
	return result, nil
}

func (repository *Repository) prepareNewInterruptedStorageTransfer(ctx context.Context, ref AttemptRef, revision int64,
	scope InterruptedPostgresReplicationStorageTransfer, scopeSHA256 string, at time.Time,
	result *PreparedInterruptedPostgresReplicationStorageTransfer,
) error {
	if !validPostgresReplicationProtectedSetupDigest(scopeSHA256) {
		return invalidPostgresReplicationStorageTransfer()
	}
	loaded, err := repository.load(ctx, ref, revision)
	if err != nil {
		return err
	}
	if loaded.view.Work.Task.Task.Stop != nil || loaded.view.Work.Item.Item.ForwardRevoked {
		return invalidPostgresReplicationStorageTransfer()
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
	shutdown := scope.Shutdown
	expires := at.Add(change.PostgresReplicationStorageTransferWindow)
	raw, err := encode(postgresReplicationStorageTransferKind, storedPostgresReplicationStorageTransfer{
		Attempt:          ref,
		ShutdownRevision: shutdown.ObservationRevision,
		ShutdownEvidence: shutdown.ObservationEvidence,
		AdmittedAt:       at,
		ExpiresAt:        expires,
		Recovery: &storedPostgresReplicationEffectRecovery{Actor: shutdown.Promotion.WriterFence.Replacement,
			ExecutorRevision: loaded.view.ExecutorRevision, ScopeSHA256: scopeSHA256},
	})
	if err != nil {
		return err
	}
	result.Grant = change.PostgresReplicationStorageTransferGrant{
		ShutdownGrant:    shutdown.Grant,
		Shutdown:         shutdown.Observation,
		ShutdownRevision: shutdown.ObservationRevision,
		AdmittedAt:       at,
		ExpiresAt:        expires,
	}
	result.Evidence = evidence(raw, shutdown.Promotion.Stage.Plan)
	result.Change.Mutations = []keyvalue.Mutation{
		{Type: keyvalue.MutationPut, Key: postgresReplicationStorageTransferKey(ref.WorkID), Value: raw},
	}
	return nil
}

// PrepareInterruptedPostgresReplicationStorageTransferObservation records the
// exact transferred inode without creating or starting a serving runtime.
func (repository *Repository) PrepareInterruptedPostgresReplicationStorageTransferObservation(
	ctx context.Context,
	ref AttemptRef,
	revision int64,
	actor workexecution.Identity,
	request change.PostgresReplicationStorageTransferObservation,
	scopeSHA256 string,
	at time.Time,
) (PreparedInterruptedPostgresReplicationStorageTransferObservation, error) {
	var zero PreparedInterruptedPostgresReplicationStorageTransferObservation
	scope, err := repository.ReadInterruptedPostgresReplicationStorageTransfer(ctx, ref, revision, actor, at)
	if err != nil {
		return zero, err
	}
	if scope.Grant.Revision <= scope.Shutdown.ObservationRevision ||
		!validPostgresReplicationProtectedSetupDigest(scopeSHA256) {
		return zero, invalidPostgresReplicationStorageTransfer()
	}
	proof, err := request.Reference(scope.Grant)
	if err != nil {
		return zero, err
	}
	key := postgresReplicationStorageTransferObservationKey(ref.WorkID)
	result := PreparedInterruptedPostgresReplicationStorageTransferObservation{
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
			return zero, invalidPostgresReplicationStorageTransfer()
		}
	} else {
		fence := scope.Shutdown.Promotion.WriterFence
		if !freshPostgresReplicationStandbyObservation(request.ObservedAt, fence.Forward.Deadline, at) ||
			at.Sub(request.ObservedAt) > postgresReplicationWriterFencePreflightAge {
			return zero, invalidPostgresReplicationStorageTransfer()
		}
		raw, err := encode(
			postgresReplicationStorageTransferObservationKind,
			storedPostgresReplicationStorageTransferObservation{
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

func (repository *Repository) CommitInterruptedPostgresReplicationStorageTransfer(ctx context.Context,
	prepared PreparedInterruptedPostgresReplicationStorageTransfer, session []keyvalue.Condition,
) (int64, error) {
	defer keyvalue.ClearMutationValues(prepared.Change.Mutations)
	if prepared.Grant != prepared.sealedGrant || prepared.Evidence != prepared.seal.proof ||
		prepared.ReplayRevision != prepared.seal.replay {
		return 0, invalidPostgresReplicationStorageTransfer()
	}
	return repository.commitInterruptedPostgresReplicationEffect(ctx, prepared.Change, prepared.seal, session,
		invalidPostgresReplicationStorageTransfer)
}

func (repository *Repository) CommitInterruptedPostgresReplicationStorageTransferObservation(ctx context.Context,
	prepared PreparedInterruptedPostgresReplicationStorageTransferObservation, session []keyvalue.Condition,
) (int64, error) {
	defer keyvalue.ClearMutationValues(prepared.Change.Mutations)
	if prepared.Observation != prepared.sealedProof || prepared.Evidence != prepared.seal.proof ||
		prepared.ReplayRevision != prepared.seal.replay {
		return 0, invalidPostgresReplicationStorageTransfer()
	}
	return repository.commitInterruptedPostgresReplicationEffect(
		ctx,
		prepared.Change,
		prepared.seal,
		session,
		invalidPostgresReplicationStorageTransfer,
	)
}
