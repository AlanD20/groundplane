package backingchange

import (
	"context"
	"slices"
	"time"

	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/networkname"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
)

type InterruptedPostgresReplicationServingStart struct {
	Create                InterruptedPostgresReplicationServingCreate
	Grant                 executionplan.PostgresReplicationServingStartGrant
	GrantActor            workexecution.Identity
	GrantScopeSHA256      string
	GrantEvidence         workexecution.Input
	Observation           executionplan.PostgresReplicationServingStarted
	ObservationRevision   int64
	ObservationEvidence   workexecution.Input
	ObservationRecordedAt time.Time
	Conditions            []keyvalue.Condition
	deliveryGuards        []keyvalue.Condition
	observationRecovery   *storedPostgresReplicationEffectRecovery
}

// ReadInterruptedPostgresReplicationServingStart opens the exact dormant
// container receipt and any consumed Start authority for a replacing Agent.
func (repository *Repository) ReadInterruptedPostgresReplicationServingStart(ctx context.Context,
	ref AttemptRef, revision int64, actor workexecution.Identity, at time.Time,
) (InterruptedPostgresReplicationServingStart, error) {
	return repository.readInterruptedPostgresReplicationServingStart(
		ctx,
		ref,
		revision,
		actor,
		at,
		interruptedPostgresThroughServingStart,
	)
}

func (repository *Repository) readInterruptedPostgresReplicationServingStart(
	ctx context.Context,
	ref AttemptRef,
	revision int64,
	actor workexecution.Identity,
	at time.Time,
	stage interruptedPostgresActivationReadStage,
) (InterruptedPostgresReplicationServingStart, error) {
	var zero InterruptedPostgresReplicationServingStart
	create, err := repository.readInterruptedPostgresReplicationServingCreate(ctx, ref, revision, actor, at, stage)
	if err != nil {
		return zero, err
	}
	if create.ObservationRevision <= create.Grant.Revision || create.ObservationEvidence.Validate() != nil {
		return zero, invalidPostgresReplicationServingStart()
	}
	loaded, err := repository.load(ctx, ref, revision)
	if err != nil {
		return zero, err
	}
	keys := []string{postgresReplicationServingStartKey(ref.WorkID), postgresReplicationServingStartedKey(ref.WorkID)}
	rows, err := repository.readExact(ctx, revision, keys...)
	if err != nil {
		return zero, err
	}
	defer keyvalue.ClearValues(rows)
	result := InterruptedPostgresReplicationServingStart{Create: create}
	if err := result.openInterruptedServingStartGrant(ref, loaded, rows[0], at); err != nil {
		return zero, err
	}
	if err := result.openInterruptedServingStarted(ref, loaded, rows[1], at); err != nil {
		return zero, err
	}
	result.Conditions, err = joinPostgresCredentialReadConditionsWithin(
		keyvalue.MaximumDirectPostgresRestoreOperationsPerArm,
		create.Conditions,
		[]keyvalue.Condition{{Key: keys[0], ModRevision: result.Grant.Revision},
			{Key: keys[1], ModRevision: result.ObservationRevision}},
	)
	if err != nil {
		return zero, err
	}
	result.deliveryGuards = slices.Clone(result.Conditions)
	return result, nil
}

func (scope *InterruptedPostgresReplicationServingStart) openInterruptedServingStartGrant(ref AttemptRef,
	loaded snapshot, row *keyvalue.KeyValue, at time.Time,
) error {
	if row == nil {
		return nil
	}
	create := scope.Create
	saved, err := decode[storedPostgresReplicationServingStart](postgresReplicationServingStartKind, row,
		postgresReplicationServingStartKey(ref.WorkID), loaded.view.Work.ReadRevision)
	if err != nil || row.Version != 1 || row.ModRevision <= create.ObservationRevision || saved.Attempt != ref ||
		saved.CreatedRevision != create.ObservationRevision || saved.CreatedEvidence != create.ObservationEvidence ||
		saved.AdmittedAt.Before(create.ObservationRecordedAt) || saved.AdmittedAt.After(at) {
		return invalidPostgresReplicationServingStart()
	}
	expires := saved.AdmittedAt.Add(executionplan.PostgresReplicationServingStartWindow)
	promotion := create.Storage.Shutdown.Promotion
	if saved.Recovery == nil {
		if create.observationRecovery != nil ||
			!saved.ExpiresAt.Equal(
				minPostgresReplicationBridgeDeadline(expires, postgresReplicationWriterFenceDeadline(loaded)),
			) {
			return invalidPostgresReplicationServingStart()
		}
		scope.GrantActor = ref.Executor
	} else {
		if !saved.Recovery.valid(ref, loaded, row.ModRevision, promotion.WriterFence.Replacement) ||
			saved.AdmittedAt.Before(promotion.WriterFence.Forward.Deadline) || !saved.ExpiresAt.Equal(expires) {
			return invalidPostgresReplicationServingStart()
		}
		scope.GrantActor, scope.GrantScopeSHA256 = saved.Recovery.Actor, saved.Recovery.ScopeSHA256
	}
	scope.Grant = executionplan.PostgresReplicationServingStartGrant{
		Effect: promotion.Enable, Created: create.Observation, CreatedEvidence: create.ObservationEvidence,
		CreatedRevision: create.ObservationRevision, Revision: row.ModRevision,
		AdmittedAt: saved.AdmittedAt, ExpiresAt: saved.ExpiresAt, Replay: true,
	}
	if scope.Grant.Validate() != nil {
		return invalidPostgresReplicationServingStart()
	}
	scope.GrantEvidence = evidence(row.Value, promotion.Stage.Plan)
	return nil
}

func (scope *InterruptedPostgresReplicationServingStart) openInterruptedServingStarted(ref AttemptRef,
	loaded snapshot, row *keyvalue.KeyValue, at time.Time,
) error {
	if row == nil {
		return nil
	}
	saved, err := decode[storedPostgresReplicationServingStarted](postgresReplicationServingStartedKind, row,
		postgresReplicationServingStartedKey(ref.WorkID), loaded.view.Work.ReadRevision)
	if err != nil || row.Version != 1 || scope.Grant.Revision == 0 || row.ModRevision <= scope.Grant.Revision ||
		saved.Attempt != ref || saved.RecordedAt.After(at) ||
		!freshPostgresReplicationStandbyObservation(
			saved.Observation.ObservedAt,
			scope.Grant.AdmittedAt,
			saved.RecordedAt,
		) ||
		saved.RecordedAt.Sub(saved.Observation.ObservedAt) > postgresReplicationWriterFencePreflightAge {
		return invalidPostgresReplicationServingStart()
	}
	if saved.Recovery != nil {
		fence := scope.Create.Storage.Shutdown.Promotion.WriterFence
		if !saved.Recovery.valid(ref, loaded, row.ModRevision, fence.Replacement) ||
			saved.Observation.ObservedAt.Before(fence.Forward.Deadline) {
			return invalidPostgresReplicationServingStart()
		}
	} else if scope.GrantScopeSHA256 != "" {
		return invalidPostgresReplicationServingStart()
	}
	scope.ObservationEvidence, err = scope.servingStartedReference(saved.Observation)
	if err != nil {
		return err
	}
	scope.Observation, scope.ObservationRevision, scope.ObservationRecordedAt, scope.observationRecovery =
		saved.Observation, row.ModRevision, saved.RecordedAt, saved.Recovery
	return nil
}

func (scope InterruptedPostgresReplicationServingStart) servingStartedReference(
	observation executionplan.PostgresReplicationServingStarted,
) (workexecution.Input, error) {
	shutdown := scope.Create.Storage.Shutdown
	serving := shutdown.Promotion.WriterFence.Isolation.Intent.Binding.Serving
	network, err := networkname.New(serving.Network)
	if err != nil || observation.Network != network || observation.NetworkID != serving.NetworkID ||
		observation.EndpointID == serving.EndpointID {
		return workexecution.Input{}, invalidPostgresReplicationServingStart()
	}
	return observation.Reference(scope.Grant, shutdown.Observation)
}

func (repository *Repository) ConfirmInterruptedPostgresReplicationServingStartDelivery(ctx context.Context,
	scope InterruptedPostgresReplicationServingStart, session []keyvalue.Condition,
) error {
	if scope.Create.ObservationRevision <= 0 || !slices.Equal(scope.Conditions, scope.deliveryGuards) {
		return invalidPostgresReplicationServingStart()
	}
	guards, err := joinPostgresCredentialReadConditionsWithin(
		keyvalue.MaximumDirectPostgresRestoreOperationsPerArm, scope.Conditions, session)
	if err != nil {
		return err
	}
	return repository.confirmGrantReplay(ctx, guards, keyvalue.MaximumDirectPostgresRestoreOperationsPerArm)
}

func (repository *Repository) ReadInterruptedPostgresReplicationServingStartInput(ctx context.Context,
	ref AttemptRef, revision int64, actor workexecution.Identity, at time.Time,
) (InterruptedPostgresReplicationServingCreateInput, error) {
	var zero InterruptedPostgresReplicationServingCreateInput
	scope, err := repository.ReadInterruptedPostgresReplicationServingStart(ctx, ref, revision, actor, at)
	if err != nil {
		return zero, err
	}
	if scope.ObservationRevision != 0 && at.Before(scope.Grant.ExpiresAt) {
		return zero, invalidPostgresReplicationServingStart()
	}
	return repository.readInterruptedPostgresReplicationServingInput(ctx, ref, revision, scope.Create,
		scope.deliveryGuards, interruptedPostgresThroughServingStart)
}

func (repository *Repository) ConfirmInterruptedPostgresReplicationServingStartInput(ctx context.Context,
	input InterruptedPostgresReplicationServingCreateInput, session []keyvalue.Condition,
) error {
	return repository.confirmInterruptedPostgresReplicationServingInput(
		ctx,
		input,
		session,
		interruptedPostgresThroughServingStart,
	)
}
