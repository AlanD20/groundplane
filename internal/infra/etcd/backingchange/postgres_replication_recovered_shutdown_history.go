package backingchange

import (
	"context"
	"slices"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
)

type InterruptedPostgresReplicationPrivateShutdown struct {
	Promotion             InterruptedPostgresReplicationPrivatePromotion
	Grant                 change.PostgresReplicationPrivateShutdownGrant
	GrantEvidence         workexecution.Input
	GrantActor            workexecution.Identity
	GrantScopeSHA256      string
	Observation           change.PostgresReplicationPrivateShutdownObservation
	ObservationRevision   int64
	ObservationEvidence   workexecution.Input
	ObservationRecordedAt time.Time
	Conditions            []keyvalue.Condition
	deliveryGuards        []keyvalue.Condition
	observationRecovery   *storedPostgresReplicationEffectRecovery
}

// ReadInterruptedPostgresReplicationPrivateShutdown opens the exact promoted
// private timeline and any durable shutdown authority under EnableCandidate.
func (repository *Repository) ReadInterruptedPostgresReplicationPrivateShutdown(ctx context.Context,
	ref AttemptRef, revision int64, actor workexecution.Identity, at time.Time,
) (InterruptedPostgresReplicationPrivateShutdown, error) {
	return repository.readInterruptedPostgresReplicationPrivateShutdown(
		ctx,
		ref,
		revision,
		actor,
		at,
		interruptedPostgresThroughShutdown,
	)
}

func (repository *Repository) readInterruptedPostgresReplicationPrivateShutdown(
	ctx context.Context,
	ref AttemptRef,
	revision int64,
	actor workexecution.Identity,
	at time.Time,
	stage interruptedPostgresActivationReadStage,
) (InterruptedPostgresReplicationPrivateShutdown, error) {
	var zero InterruptedPostgresReplicationPrivateShutdown
	promotion, err := repository.readInterruptedPostgresReplicationPrivatePromotion(
		ctx,
		ref,
		revision,
		actor,
		at,
		stage,
	)
	if err != nil {
		return zero, err
	}
	if promotion.ObservationRevision <= promotion.Grant.Revision || promotion.ObservationEvidence.Validate() != nil {
		return zero, invalidPostgresReplicationPrivateShutdown()
	}
	loaded, err := repository.load(ctx, ref, revision)
	if err != nil {
		return zero, err
	}
	keys := []string{
		postgresReplicationPrivateShutdownKey(ref.WorkID),
		postgresReplicationPrivateShutdownObservationKey(ref.WorkID),
	}
	rows, err := repository.readExact(ctx, revision, keys...)
	if err != nil {
		return zero, err
	}
	defer keyvalue.ClearValues(rows)
	result := InterruptedPostgresReplicationPrivateShutdown{Promotion: promotion}
	if err := result.openInterruptedShutdownGrant(ref, loaded, rows[0], at); err != nil {
		return zero, err
	}
	if err := result.openInterruptedShutdownObservation(ref, loaded, rows[1], at); err != nil {
		return zero, err
	}
	result.Conditions, err = joinPostgresCredentialReadConditionsWithin(
		keyvalue.MaximumDirectPostgresRestoreOperationsPerArm,
		promotion.Conditions,
		[]keyvalue.Condition{{Key: keys[0], ModRevision: result.Grant.Revision},
			{Key: keys[1], ModRevision: result.ObservationRevision}},
	)
	if err != nil {
		return zero, err
	}
	result.deliveryGuards = slices.Clone(result.Conditions)
	return result, nil
}

func (scope *InterruptedPostgresReplicationPrivateShutdown) openInterruptedShutdownGrant(ref AttemptRef,
	loaded snapshot, row *keyvalue.KeyValue, at time.Time,
) error {
	if row == nil {
		return nil
	}
	promotion := scope.Promotion
	saved, err := decode[storedPostgresReplicationPrivateShutdown](postgresReplicationPrivateShutdownKind, row,
		postgresReplicationPrivateShutdownKey(ref.WorkID), loaded.view.Work.ReadRevision)
	if err != nil || row.Version != 1 || row.ModRevision <= promotion.ObservationRevision || saved.Attempt != ref ||
		saved.PromotionRevision != promotion.ObservationRevision || saved.PromotionEvidence != promotion.ObservationEvidence ||
		saved.AdmittedAt.Before(promotion.ObservationRecordedAt) || saved.AdmittedAt.After(at) {
		return invalidPostgresReplicationPrivateShutdown()
	}
	if saved.Recovery == nil {
		expiry := minPostgresReplicationBridgeDeadline(
			saved.AdmittedAt.Add(change.PostgresReplicationPrivateShutdownWindow),
			postgresReplicationWriterFenceDeadline(loaded),
		)
		if promotion.observationRecovery != nil || !saved.ExpiresAt.Equal(expiry) {
			return invalidPostgresReplicationPrivateShutdown()
		}
		scope.GrantActor = ref.Executor
	} else {
		if !saved.Recovery.valid(ref, loaded, row.ModRevision, promotion.WriterFence.Replacement) ||
			saved.AdmittedAt.Before(promotion.WriterFence.Forward.Deadline) ||
			!saved.ExpiresAt.Equal(saved.AdmittedAt.Add(change.PostgresReplicationPrivateShutdownWindow)) {
			return invalidPostgresReplicationPrivateShutdown()
		}
		scope.GrantActor, scope.GrantScopeSHA256 = saved.Recovery.Actor, saved.Recovery.ScopeSHA256
	}
	scope.Grant = change.PostgresReplicationPrivateShutdownGrant{Promotion: promotion.Observation,
		PromotionRevision: promotion.ObservationRevision, Revision: row.ModRevision,
		AdmittedAt: saved.AdmittedAt, ExpiresAt: saved.ExpiresAt, Replay: true}
	if scope.Grant.Validate() != nil {
		return invalidPostgresReplicationPrivateShutdown()
	}
	scope.GrantEvidence = evidence(row.Value, promotion.Stage.Plan)
	return nil
}

func (scope *InterruptedPostgresReplicationPrivateShutdown) openInterruptedShutdownObservation(ref AttemptRef,
	loaded snapshot, row *keyvalue.KeyValue, at time.Time,
) error {
	if row == nil {
		return nil
	}
	saved, err := decode[storedPostgresReplicationPrivateShutdownObservation](
		postgresReplicationPrivateShutdownObservationKind,
		row,
		postgresReplicationPrivateShutdownObservationKey(ref.WorkID),
		loaded.view.Work.ReadRevision,
	)
	if err != nil || row.Version != 1 || scope.Grant.Revision == 0 || row.ModRevision <= scope.Grant.Revision ||
		saved.Attempt != ref ||
		saved.RecordedAt.After(at) ||
		!freshPostgresReplicationStandbyObservation(
			saved.Observation.ObservedAt,
			scope.Grant.AdmittedAt,
			saved.RecordedAt,
		) ||
		saved.RecordedAt.Sub(saved.Observation.ObservedAt) > postgresReplicationWriterFencePreflightAge {
		return invalidPostgresReplicationPrivateShutdown()
	}
	if saved.Recovery != nil {
		fence := scope.Promotion.WriterFence
		if !saved.Recovery.valid(ref, loaded, row.ModRevision, fence.Replacement) ||
			saved.Observation.ObservedAt.Before(fence.Forward.Deadline) {
			return invalidPostgresReplicationPrivateShutdown()
		}
	} else if scope.GrantScopeSHA256 != "" {
		return invalidPostgresReplicationPrivateShutdown()
	}
	scope.ObservationEvidence, err = saved.Observation.Reference(scope.Grant)
	if err != nil {
		return err
	}
	scope.Observation, scope.ObservationRevision, scope.ObservationRecordedAt, scope.observationRecovery =
		saved.Observation, row.ModRevision, saved.RecordedAt, saved.Recovery
	return nil
}

// ConfirmInterruptedPostgresReplicationPrivateShutdownDelivery guards only
// inspection of the authorized private process and its clean shutdown proof.
func (repository *Repository) ConfirmInterruptedPostgresReplicationPrivateShutdownDelivery(ctx context.Context,
	scope InterruptedPostgresReplicationPrivateShutdown, session []keyvalue.Condition,
) error {
	workID := scope.Promotion.WriterFence.Forward.WorkItemID
	if scope.ObservationRevision != 0 || scope.Promotion.ObservationRevision <= scope.Promotion.Grant.Revision ||
		!slices.Equal(scope.Conditions, scope.deliveryGuards) ||
		!slices.Contains(
			scope.deliveryGuards,
			keyvalue.Condition{Key: postgresReplicationPrivateShutdownKey(workID), ModRevision: scope.Grant.Revision},
		) ||
		!slices.Contains(
			scope.deliveryGuards,
			keyvalue.Condition{Key: postgresReplicationPrivateShutdownObservationKey(workID)},
		) {
		return invalidPostgresReplicationPrivateShutdown()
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
