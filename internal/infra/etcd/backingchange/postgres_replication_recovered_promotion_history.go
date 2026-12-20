package backingchange

import (
	"context"
	"slices"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
)

type InterruptedPostgresReplicationPrivatePromotion struct {
	InterruptedPostgresReplicationEnableCandidate
	Intent                change.PostgresReplicationPrivatePromotionIntent
	EnableRevision        int64
	EnableEvidence        workexecution.Input
	EnableRecordedAt      time.Time
	BeforeEnable          *change.PostgresReplicationPrePromotionObservation
	Grant                 change.PostgresReplicationPrivatePromotionGrant
	GrantEvidence         workexecution.Input
	GrantActor            workexecution.Identity
	GrantScopeSHA256      string
	Observation           change.PostgresReplicationPrivatePromotionObservation
	ObservationRevision   int64
	ObservationEvidence   workexecution.Input
	ObservationRecordedAt time.Time
	grantRecovery         *storedPostgresReplicationEffectRecovery
	observationRecovery   *storedPostgresReplicationEffectRecovery
}

type storedPostgresReplicationEffectRecovery struct {
	Actor            workexecution.Identity `json:"actor"`
	ExecutorRevision int64                  `json:"executor_revision"`
	ScopeSHA256      string                 `json:"scope_sha256"`
}

type interruptedPostgresActivationReadStage uint8

const (
	interruptedPostgresThroughPromotion interruptedPostgresActivationReadStage = iota
	interruptedPostgresThroughShutdown
	interruptedPostgresThroughStorageTransfer
	interruptedPostgresThroughServingCreate
	interruptedPostgresThroughServingStart
	interruptedPostgresThroughDirectEndpoint
	interruptedPostgresThroughManagedEndpoint
	interruptedPostgresThroughDirectServing
	interruptedPostgresThroughManagedServing
	interruptedPostgresThroughDirectRetirement
	interruptedPostgresThroughManagedRetirement
	interruptedPostgresThroughDirectRestartPolicy
	interruptedPostgresThroughManagedRestartPolicy
)

// ReadInterruptedPostgresReplicationPrivatePromotion opens only the private
// promotion substep and reopens any consumed dispatch as read-only history.
func (repository *Repository) ReadInterruptedPostgresReplicationPrivatePromotion(ctx context.Context,
	ref AttemptRef, revision int64, actor workexecution.Identity, at time.Time,
) (InterruptedPostgresReplicationPrivatePromotion, error) {
	return repository.readInterruptedPostgresReplicationPrivatePromotion(
		ctx,
		ref,
		revision,
		actor,
		at,
		interruptedPostgresThroughPromotion,
	)
}

func (repository *Repository) readInterruptedPostgresReplicationPrivatePromotion(
	ctx context.Context,
	ref AttemptRef,
	revision int64,
	actor workexecution.Identity,
	at time.Time,
	stage interruptedPostgresActivationReadStage,
) (InterruptedPostgresReplicationPrivatePromotion, error) {
	var zero InterruptedPostgresReplicationPrivatePromotion
	interrupted, err := repository.ReadPostgresReplicationInterruption(ctx, ref, revision, actor, at)
	if err != nil {
		return zero, err
	}
	if at.Before(interrupted.Forward.Deadline) {
		return zero, invalidPostgresReplicationPrivatePromotion()
	}
	loaded, err := repository.load(ctx, ref, revision)
	if err != nil {
		return zero, err
	}
	activated := stage >= interruptedPostgresThroughDirectEndpoint
	boundary, err := repository.interruptedPromotionEnableBoundary(ctx, ref, loaded, interrupted, stage, at)
	if err != nil {
		return zero, err
	}
	cutover := boundary.cutover
	base, err := repository.readInterruptedPostgresReplayCutoff(ctx, ref, loaded, actor, at)
	if err != nil {
		return zero, err
	}
	receiptKey := ReceiptKey(ref.WorkID, 3)
	rows, err := repository.readExact(ctx, revision, receiptKey)
	if err != nil {
		return zero, err
	}
	defer keyvalue.ClearValues(rows)
	if rows[0] == nil || rows[0].ModRevision >= boundary.revision {
		return zero, invalidPostgresReplicationPrivatePromotion()
	}
	enable, err := repository.openInterruptedEnableReplay(ctx, ref, loaded, base, rows[0].ModRevision, at, activated)
	if err != nil {
		return zero, err
	}
	enable.EnableStage, enable.Enable = cutover, *cutover.Pending
	result := InterruptedPostgresReplicationPrivatePromotion{
		InterruptedPostgresReplicationEnableCandidate: enable,
		EnableRevision:   boundary.revision,
		EnableEvidence:   boundary.proof,
		EnableRecordedAt: boundary.recordedAt,
	}
	fence := cutover.Receipts[1]
	source, err := change.OpenPostgresReplicationCutoff(
		loaded.state.Plan,
		fence.Effect,
		fence.Proof,
		result.CutoffEvidence,
		result.Cutoff.Cutoff,
		result.WriterFence.Standby.Standby.SourceFloor,
	)
	if err != nil {
		return zero, err
	}
	result.Intent = change.PostgresReplicationPrivatePromotionIntent{
		Effect:            enable.Enable,
		EnableRevision:    result.EnableRevision,
		Standby:           result.WriterFence.Standby.Standby,
		CutoffRevision:    result.CutoffRevision,
		ReplayRevision:    result.ReplayRevision,
		CutoffEvidence:    result.CutoffEvidence,
		ReplayEvidence:    result.ReplayEvidence,
		IsolationEvidence: fence.Proof,
		Source:            source.Identity,
	}
	if result.Intent.Validate() != nil {
		return zero, invalidPostgresReplicationPrivatePromotion()
	}
	phase, err := repository.readInterruptedPromotionRows(ctx, ref, loaded, &result, at)
	if err != nil {
		return zero, err
	}
	locks, publication, err := repository.readLocks(ctx, loaded)
	if err != nil {
		return zero, err
	}
	reservations, err := repository.readReservations(ctx, loaded, publication)
	if err != nil {
		return zero, err
	}
	bridge, err := repository.preparePostgresReplicationReviewedBridgeRelease(ctx, loaded)
	if err != nil {
		return zero, err
	}
	keyvalue.ClearMutationValues(bridge.Mutations)
	later, err := repository.readInterruptedPromotionAbsences(ctx, ref, revision, actor, stage)
	if err != nil {
		return zero, err
	}
	result.Conditions, err = joinPostgresCredentialReadConditionsWithin(
		keyvalue.MaximumDirectPostgresRestoreOperationsPerArm,
		result.Conditions,
		interrupted.Conditions,
		boundary.guards,
		locks,
		reservations,
		bridge.Conditions,
		phase,
		later,
	)
	if err != nil {
		return zero, err
	}
	result.deliveryGuards = slices.Clone(result.Conditions)
	return result, nil
}

func (repository *Repository) readInterruptedPromotionRows(ctx context.Context, ref AttemptRef, loaded snapshot,
	scope *InterruptedPostgresReplicationPrivatePromotion, at time.Time,
) ([]keyvalue.Condition, error) {
	revision, workID := loaded.view.Work.ReadRevision, ref.WorkID
	keys := []string{
		GrantKey(workID, 4),
		postgresReplicationRecoveredEnableKey(workID),
		postgresReplicationPrivatePromotionKey(workID),
		postgresReplicationPrivatePromotionObservationKey(workID),
	}
	rows, err := repository.readExact(ctx, revision, keys...)
	if err != nil {
		return nil, err
	}
	defer keyvalue.ClearValues(rows)
	parent, err := decode[storedGrant](grantKind, rows[0], keys[0], revision)
	if err != nil || rows[0].Version != 1 || rows[0].ModRevision != scope.EnableRevision ||
		parent != (storedGrant{Attempt: ref, Effect: scope.Enable}) || evidence(rows[0].Value, scope.Stage.Plan) != scope.EnableEvidence {
		return nil, invalidPostgresReplicationPrivatePromotion()
	}
	if err := openInterruptedPromotionEnable(ref, revision, rows[1], scope); err != nil {
		return nil, err
	}
	if err := openInterruptedPromotionGrant(ref, loaded, rows[2], scope, at); err != nil {
		return nil, err
	}
	if err := openInterruptedPromotionObservation(ref, loaded, rows[3], scope, at); err != nil {
		return nil, err
	}
	guards := make([]keyvalue.Condition, len(keys))
	for index, key := range keys {
		guards[index].Key = key
		if rows[index] != nil {
			guards[index].ModRevision = rows[index].ModRevision
		}
	}
	return guards, nil
}

func openInterruptedPromotionEnable(ref AttemptRef, revision int64, row *keyvalue.KeyValue,
	scope *InterruptedPostgresReplicationPrivatePromotion,
) error {
	if row == nil {
		return nil
	}
	saved, err := decode[storedPostgresReplicationRecoveredEnable](postgresReplicationRecoveredEnableKind, row,
		postgresReplicationRecoveredEnableKey(ref.WorkID), revision)
	actor := scope.WriterFence.Replacement
	if err != nil || row.Version != 1 || row.ModRevision != scope.EnableRevision || saved.Attempt != ref ||
		!historicalPromotionRecoveryActor(ref.Executor, actor, saved.Actor) ||
		!validPostgresReplicationProtectedSetupDigest(saved.ScopeSHA256) ||
		!freshPostgresReplicationStandbyObservation(
			saved.Observation.ObservedAt,
			scope.ReplayRecordedAt,
			scope.EnableRecordedAt,
		) ||
		scope.EnableRecordedAt.Sub(saved.Observation.ObservedAt) > postgresReplicationWriterFencePreflightAge ||
		saved.Observation.ObservedAt.Before(scope.WriterFence.Forward.Deadline) ||
		saved.Observation.Validate(scope.ReplayRevision, scope.ReplayEvidence, scope.Intent.Source) != nil {
		return invalidPostgresReplicationPrivatePromotion()
	}
	replayed, err := change.OpenPostgresReplicationReplayCandidate(
		scope.WriterFence.Plan,
		scope.Stage,
		scope.ReplayEvidence,
		scope.Replay.Proof,
		scope.Cutoff.Cutoff,
	)
	if err != nil || !saved.Observation.ContinuesReplay(replayed.Replay) {
		return invalidPostgresReplicationPrivatePromotion()
	}
	scope.BeforeEnable = &saved.Observation
	return nil
}

func openInterruptedPromotionGrant(ref AttemptRef, loaded snapshot, row *keyvalue.KeyValue,
	scope *InterruptedPostgresReplicationPrivatePromotion, at time.Time,
) error {
	if row == nil {
		return nil
	}
	saved, err := decode[storedPostgresReplicationPrivatePromotion](postgresReplicationPrivatePromotionKind, row,
		postgresReplicationPrivatePromotionKey(ref.WorkID), loaded.view.Work.ReadRevision)
	if err != nil || row.Version != 1 || row.ModRevision <= scope.EnableRevision || saved.Attempt != ref ||
		!validPostgresReplicationPrivatePromotionPreflight(
			saved.Preflight,
			scope.Intent,
			scope.EnableRecordedAt,
			saved.AdmittedAt,
		) ||
		saved.AdmittedAt.After(at) || !saved.ExpiresAt.After(saved.AdmittedAt) {
		return invalidPostgresReplicationPrivatePromotion()
	}
	if saved.Recovery == nil {
		if scope.BeforeEnable != nil ||
			!saved.ExpiresAt.Equal(postgresReplicationPrivatePromotionExpiry(saved.AdmittedAt,
				postgresReplicationWriterFenceDeadline(loaded))) {
			return invalidPostgresReplicationPrivatePromotion()
		}
		scope.GrantActor = ref.Executor
	} else {
		if !saved.Recovery.valid(ref, loaded, row.ModRevision, scope.WriterFence.Replacement) ||
			saved.AdmittedAt.Before(scope.WriterFence.Forward.Deadline) ||
			!saved.ExpiresAt.Equal(saved.AdmittedAt.Add(change.PostgresReplicationPrivatePromotionWindow)) ||
			!scope.continuesPromotionReplay(saved.Preflight) {
			return invalidPostgresReplicationPrivatePromotion()
		}
		scope.GrantActor, scope.GrantScopeSHA256, scope.grantRecovery = saved.Recovery.Actor, saved.Recovery.ScopeSHA256, saved.Recovery
	}
	scope.Grant = change.PostgresReplicationPrivatePromotionGrant{Preflight: saved.Preflight, Revision: row.ModRevision,
		AdmittedAt: saved.AdmittedAt, ExpiresAt: saved.ExpiresAt, Replay: true}
	scope.GrantEvidence = evidence(row.Value, scope.Stage.Plan)
	return nil
}

func openInterruptedPromotionObservation(ref AttemptRef, loaded snapshot, row *keyvalue.KeyValue,
	scope *InterruptedPostgresReplicationPrivatePromotion, at time.Time,
) error {
	if row == nil {
		return nil
	}
	saved, err := decode[storedPostgresReplicationPrivatePromotionObservation](
		postgresReplicationPrivatePromotionObservationKind,
		row,
		postgresReplicationPrivatePromotionObservationKey(ref.WorkID),
		loaded.view.Work.ReadRevision,
	)
	if err != nil || row.Version != 1 || scope.Grant.Revision == 0 || row.ModRevision <= scope.Grant.Revision ||
		saved.Attempt != ref ||
		saved.RecordedAt.After(at) ||
		saved.Observation.Validate(scope.Grant) != nil ||
		!freshPostgresReplicationStandbyObservation(
			saved.Observation.ObservedAt,
			scope.Grant.AdmittedAt,
			saved.RecordedAt,
		) ||
		saved.RecordedAt.Sub(saved.Observation.ObservedAt) > postgresReplicationWriterFencePreflightAge {
		return invalidPostgresReplicationPrivatePromotion()
	}
	if saved.Recovery != nil {
		if !saved.Recovery.valid(ref, loaded, row.ModRevision, scope.WriterFence.Replacement) ||
			saved.Observation.ObservedAt.Before(scope.WriterFence.Forward.Deadline) {
			return invalidPostgresReplicationPrivatePromotion()
		}
	} else if scope.grantRecovery != nil {
		return invalidPostgresReplicationPrivatePromotion()
	}
	scope.ObservationEvidence, err = saved.Observation.Reference()
	if err != nil {
		return err
	}
	scope.Observation, scope.ObservationRevision, scope.ObservationRecordedAt, scope.observationRecovery =
		saved.Observation, row.ModRevision, saved.RecordedAt, saved.Recovery
	return nil
}

func (repository *Repository) readInterruptedPromotionAbsences(ctx context.Context, ref AttemptRef, revision int64,
	actor workexecution.Identity, stage interruptedPostgresActivationReadStage,
) ([]keyvalue.Condition, error) {
	workID := ref.WorkID
	keys := slices.DeleteFunc(
		interruptedPostgresReplicationWriterFenceExclusions(workID, actor),
		func(key string) bool {
			if stage >= interruptedPostgresThroughShutdown && (key == postgresReplicationPrivateShutdownKey(workID) ||
				key == postgresReplicationPrivateShutdownObservationKey(workID)) {
				return true
			}
			if stage >= interruptedPostgresThroughStorageTransfer &&
				(key == postgresReplicationStorageTransferKey(workID) ||
					key == postgresReplicationStorageTransferObservationKey(workID)) {
				return true
			}
			if stage >= interruptedPostgresThroughServingCreate &&
				(key == postgresReplicationServingCreateKey(workID) || key == postgresReplicationServingCreatedKey(workID)) {
				return true
			}
			if stage >= interruptedPostgresThroughServingStart &&
				(key == postgresReplicationServingStartKey(workID) || key == postgresReplicationServingStartedKey(workID)) {
				return true
			}
			if stage >= interruptedPostgresThroughDirectEndpoint &&
				(key == postgresReplicationEnableCandidateKey(workID) || key == ReceiptKey(workID, 4) || key == GrantKey(workID, 5)) {
				return true
			}
			if stage >= interruptedPostgresThroughDirectServing &&
				(key == ReceiptKey(workID, 5) || key == GrantKey(workID, 6)) {
				return true
			}
			if (stage == interruptedPostgresThroughDirectServing || stage == interruptedPostgresThroughDirectRetirement ||
				stage == interruptedPostgresThroughDirectRestartPolicy) &&
				key == postgresReplicationDirectEndpointKey(workID) {
				return true
			}
			if stage >= interruptedPostgresThroughDirectRetirement &&
				(key == ReceiptKey(workID, 6) || key == postgresReplicationVerifiedServingKey(workID) ||
					key == postgresReplicationOriginalRetirementKey(workID)) {
				return true
			}
			if stage >= interruptedPostgresThroughDirectRestartPolicy &&
				(key == postgresReplicationOriginalRetiredKey(workID) || key == postgresReplicationReplacementRestartKey(workID)) {
				return true
			}
			return key == GrantKey(workID, 3) || key == GrantKey(workID, 4) || key == ReceiptKey(workID, 2) ||
				key == ReceiptKey(
					workID,
					3,
				) || key == postgresReplicationCutoffKey(workID) || key == postgresReplicationReplayKey(workID) ||
				key == postgresReplicationPrivatePromotionKey(
					workID,
				) || key == postgresReplicationPrivatePromotionObservationKey(workID)
		},
	)
	managedSwitchCommitted := stage == interruptedPostgresThroughManagedServing ||
		stage == interruptedPostgresThroughManagedRetirement || stage == interruptedPostgresThroughManagedRestartPolicy
	for _, key := range managedPostgresEndpointEffectKeys(workID) {
		if (stage == interruptedPostgresThroughManagedEndpoint || managedSwitchCommitted) &&
			(key == managedEndpointDispatchKey(workID) || key == managedReplicationEndpointContinuationKey(workID)) {
			continue
		}
		if !managedSwitchCommitted || key != managedEndpointReceiptKey(workID) {
			keys = append(keys, key)
		}
	}
	return repository.requirePostgresReplicationProtectedSetupAbsence(ctx, revision, nil, keys...)
}

func (saved storedPostgresReplicationEffectRecovery) valid(ref AttemptRef, loaded snapshot, rowRevision int64,
	current workexecution.Identity,
) bool {
	return historicalPromotionRecoveryActor(ref.Executor, current, saved.Actor) && saved.ExecutorRevision > 0 &&
		saved.ExecutorRevision <= loaded.view.ExecutorRevision && saved.ExecutorRevision < rowRevision &&
		validPostgresReplicationProtectedSetupDigest(saved.ScopeSHA256)
}

func historicalPromotionRecoveryActor(original, current, actor workexecution.Identity) bool {
	return validBridgeRetirementActor(original, actor, actor) &&
		(actor == current || actor.Generation < current.Generation)
}

func (scope InterruptedPostgresReplicationPrivatePromotion) continuesPromotionReplay(
	preflight change.PostgresReplicationPrivatePromotionPreflight,
) bool {
	replayed, err := change.OpenPostgresReplicationReplayCandidate(
		scope.WriterFence.Plan,
		scope.Stage,
		scope.ReplayEvidence,
		scope.Replay.Proof,
		scope.Cutoff.Cutoff,
	)
	if err != nil {
		return false
	}
	prior := replayed.Replay
	if scope.BeforeEnable != nil {
		prior = scope.BeforeEnable.Replay
	}
	return (change.PostgresReplicationPrePromotionObservation{Replay: preflight.Replay}).ContinuesReplay(prior)
}
