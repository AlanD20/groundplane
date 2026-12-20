package backingchange

import (
	"context"
	"encoding/hex"
	"slices"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

type InterruptedPostgresReplicationServingCreate struct {
	Storage               InterruptedPostgresReplicationStorageTransfer
	CandidateInput        workexecution.Input
	ManagedInput          workexecution.Input
	ArtifactID            string
	Grant                 executionplan.PostgresReplicationServingCreateGrant
	GrantEvidence         workexecution.Input
	GrantActor            workexecution.Identity
	GrantScopeSHA256      string
	Observation           executionplan.PostgresReplicationServingCreated
	ObservationRevision   int64
	ObservationEvidence   workexecution.Input
	ObservationRecordedAt time.Time
	Conditions            []keyvalue.Condition
	deliveryGuards        []keyvalue.Condition
	observationRecovery   *storedPostgresReplicationEffectRecovery
}

// ReadInterruptedPostgresReplicationServingCreate opens the approved dormant
// runtime identity and storage custody. It exposes no executable input bytes.
func (repository *Repository) ReadInterruptedPostgresReplicationServingCreate(ctx context.Context,
	ref AttemptRef, revision int64, actor workexecution.Identity, at time.Time,
) (InterruptedPostgresReplicationServingCreate, error) {
	return repository.readInterruptedPostgresReplicationServingCreate(
		ctx,
		ref,
		revision,
		actor,
		at,
		interruptedPostgresThroughServingCreate,
	)
}

func (repository *Repository) readInterruptedPostgresReplicationServingCreate(
	ctx context.Context,
	ref AttemptRef,
	revision int64,
	actor workexecution.Identity,
	at time.Time,
	stage interruptedPostgresActivationReadStage,
) (InterruptedPostgresReplicationServingCreate, error) {
	var zero InterruptedPostgresReplicationServingCreate
	storage, err := repository.readInterruptedPostgresReplicationStorageTransfer(ctx, ref, revision, actor, at, stage)
	if err != nil {
		return zero, err
	}
	if storage.ObservationRevision <= storage.Grant.Revision || storage.ObservationEvidence.Validate() != nil {
		return zero, invalidPostgresReplicationServingCreate()
	}
	loaded, err := repository.load(ctx, ref, revision)
	if err != nil {
		return zero, err
	}
	runtime, runtimeGuards, err := repository.openInterruptedServingCreateRuntime(ctx, ref, loaded, storage)
	if err != nil {
		return zero, err
	}
	defer clear(runtime.GetCompose().GetCanonicalYaml())
	result := InterruptedPostgresReplicationServingCreate{
		Storage:        storage,
		CandidateInput: loaded.state.Plan.CandidateInput,
		ArtifactID:     runtime.GetCompose().GetArtifactId(),
	}
	if loaded.state.Plan.Mode == change.Managed {
		_, approval, guard, err := repository.loadManagedEndpointAuthority(ctx, ref, revision, loaded)
		if err != nil {
			return zero, err
		}
		if !slices.Contains(runtimeGuards, guard) {
			return zero, invalidPostgresReplicationServingCreate()
		}
		result.ManagedInput = approval
	}
	keys := []string{postgresReplicationServingCreateKey(ref.WorkID), postgresReplicationServingCreatedKey(ref.WorkID)}
	rows, err := repository.readExact(ctx, revision, keys...)
	if err != nil {
		return zero, err
	}
	defer keyvalue.ClearValues(rows)
	if err := result.openInterruptedServingCreateGrant(ref, loaded, rows[0], at); err != nil {
		return zero, err
	}
	if err := result.openInterruptedServingCreated(ref, loaded, rows[1], at); err != nil {
		return zero, err
	}
	result.Conditions, err = joinPostgresCredentialReadConditionsWithin(
		keyvalue.MaximumDirectPostgresRestoreOperationsPerArm,
		storage.Conditions,
		runtimeGuards,
		[]keyvalue.Condition{{Key: keys[0], ModRevision: result.Grant.Revision},
			{Key: keys[1], ModRevision: result.ObservationRevision}},
	)
	if err != nil {
		return zero, err
	}
	result.deliveryGuards = slices.Clone(result.Conditions)
	return result, nil
}

func (repository *Repository) openInterruptedServingCreateRuntime(ctx context.Context, ref AttemptRef, loaded snapshot,
	storage InterruptedPostgresReplicationStorageTransfer,
) (*agentpb.BackingInstanceRuntime, []keyvalue.Condition, error) {
	runtime, guards, err := repository.readPublishedPostgresReplicationRuntimeInput(
		ctx,
		ref,
		loaded.view.Work.ReadRevision,
		loaded,
	)
	if err != nil {
		return nil, nil, err
	}
	standby := storage.Shutdown.Promotion.Intent.Standby
	if standby.CandidateInput != loaded.state.Plan.CandidateInput ||
		standby.CandidateVolume != loaded.state.Plan.CandidateVolume ||
		runtime.GetImageReference() != standby.Preparation.ImageReference ||
		"sha256:"+hex.EncodeToString(runtime.GetLocalImageIdSha256()) != standby.Created.Placement.ImageID ||
		ids.Validate(ids.KindConfig, runtime.GetCompose().GetArtifactId()) != nil {
		clear(runtime.GetCompose().GetCanonicalYaml())
		return nil, nil, invalidPostgresReplicationServingCreate()
	}
	return runtime, guards, nil
}

func (scope *InterruptedPostgresReplicationServingCreate) openInterruptedServingCreateGrant(ref AttemptRef,
	loaded snapshot, row *keyvalue.KeyValue, at time.Time,
) error {
	if row == nil {
		return nil
	}
	storage := scope.Storage
	saved, err := decode[storedPostgresReplicationServingCreate](postgresReplicationServingCreateKind, row,
		postgresReplicationServingCreateKey(ref.WorkID), loaded.view.Work.ReadRevision)
	if err != nil || row.Version != 1 || row.ModRevision <= storage.ObservationRevision || saved.Attempt != ref ||
		saved.StorageRevision != storage.ObservationRevision || saved.StorageEvidence != storage.ObservationEvidence ||
		saved.AdmittedAt.Before(storage.ObservationRecordedAt) || saved.AdmittedAt.After(at) {
		return invalidPostgresReplicationServingCreate()
	}
	expires := saved.AdmittedAt.Add(executionplan.PostgresReplicationServingCreateWindow)
	promotion := storage.Shutdown.Promotion
	if saved.Recovery == nil {
		if storage.observationRecovery != nil ||
			!saved.ExpiresAt.Equal(
				minPostgresReplicationBridgeDeadline(expires, postgresReplicationWriterFenceDeadline(loaded)),
			) {
			return invalidPostgresReplicationServingCreate()
		}
		scope.GrantActor = ref.Executor
	} else {
		if !saved.Recovery.valid(ref, loaded, row.ModRevision, promotion.WriterFence.Replacement) ||
			saved.AdmittedAt.Before(promotion.WriterFence.Forward.Deadline) || !saved.ExpiresAt.Equal(expires) {
			return invalidPostgresReplicationServingCreate()
		}
		scope.GrantActor, scope.GrantScopeSHA256 = saved.Recovery.Actor, saved.Recovery.ScopeSHA256
	}
	scope.Grant = executionplan.PostgresReplicationServingCreateGrant{
		Effect:          promotion.Enable,
		StorageEvidence: storage.ObservationEvidence,
		StorageRevision: storage.ObservationRevision,
		Revision:        row.ModRevision,
		AdmittedAt:      saved.AdmittedAt,
		ExpiresAt:       saved.ExpiresAt,
		Replay:          true,
	}
	if scope.Grant.Validate() != nil {
		return invalidPostgresReplicationServingCreate()
	}
	scope.GrantEvidence = evidence(row.Value, promotion.Stage.Plan)
	return nil
}

func (scope *InterruptedPostgresReplicationServingCreate) openInterruptedServingCreated(ref AttemptRef,
	loaded snapshot, row *keyvalue.KeyValue, at time.Time,
) error {
	if row == nil {
		return nil
	}
	saved, err := decode[storedPostgresReplicationServingCreated](postgresReplicationServingCreatedKind, row,
		postgresReplicationServingCreatedKey(ref.WorkID), loaded.view.Work.ReadRevision)
	if err != nil || row.Version != 1 || scope.Grant.Revision == 0 || row.ModRevision <= scope.Grant.Revision ||
		saved.Attempt != ref ||
		saved.RecordedAt.After(at) ||
		!freshPostgresReplicationStandbyObservation(
			saved.Observation.ObservedAt,
			scope.Grant.AdmittedAt,
			saved.RecordedAt,
		) ||
		saved.RecordedAt.Sub(saved.Observation.ObservedAt) > postgresReplicationWriterFencePreflightAge {
		return invalidPostgresReplicationServingCreate()
	}
	if saved.Recovery != nil {
		fence := scope.Storage.Shutdown.Promotion.WriterFence
		if !saved.Recovery.valid(ref, loaded, row.ModRevision, fence.Replacement) ||
			saved.Observation.ObservedAt.Before(fence.Forward.Deadline) {
			return invalidPostgresReplicationServingCreate()
		}
	} else if scope.GrantScopeSHA256 != "" {
		return invalidPostgresReplicationServingCreate()
	}
	scope.ObservationEvidence, err = scope.servingCreatedReference(saved.Observation)
	if err != nil {
		return err
	}
	scope.Observation, scope.ObservationRevision, scope.ObservationRecordedAt, scope.observationRecovery =
		saved.Observation, row.ModRevision, saved.RecordedAt, saved.Recovery
	return nil
}

func (scope InterruptedPostgresReplicationServingCreate) servingCreatedReference(
	observation executionplan.PostgresReplicationServingCreated,
) (workexecution.Input, error) {
	if observation.Candidate.Input != scope.CandidateInput || observation.Candidate.ArtifactID != scope.ArtifactID {
		return workexecution.Input{}, invalidPostgresReplicationServingCreate()
	}
	return observation.Reference(
		scope.Grant,
		scope.Storage.Observation,
		scope.Storage.Shutdown.Promotion.Intent.Standby,
	)
}

func (repository *Repository) ConfirmInterruptedPostgresReplicationServingCreateDelivery(ctx context.Context,
	scope InterruptedPostgresReplicationServingCreate, session []keyvalue.Condition,
) error {
	workID := scope.Storage.Shutdown.Promotion.WriterFence.Forward.WorkItemID
	if scope.ObservationRevision != 0 || scope.Storage.ObservationRevision <= scope.Storage.Grant.Revision ||
		!slices.Equal(scope.Conditions, scope.deliveryGuards) ||
		!slices.Contains(
			scope.deliveryGuards,
			keyvalue.Condition{Key: postgresReplicationServingCreateKey(workID), ModRevision: scope.Grant.Revision},
		) ||
		!slices.Contains(scope.deliveryGuards, keyvalue.Condition{Key: postgresReplicationServingCreatedKey(workID)}) {
		return invalidPostgresReplicationServingCreate()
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
