package backingchange

import (
	"context"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
)

type InterruptedPostgresReplicationSlot struct {
	PostgresReplicationBridgeRetirement
	change.PostgresReplicationSlotRecovery
	Replacement                   workexecution.Identity
	Attach                        change.PostgresReplicationPrivateBridgeGrant
	Attached                      change.PostgresReplicationAttachedPrivateBridge
	AttachedRevision              int64
	AttachedEvidence              workexecution.Input
	GrantEvidence                 workexecution.Input
	ReceiptEvidence               workexecution.Input
	AdmittedSeed                  bool
	SeedHelperGrantRevision       int64
	SeedHelperRetiredRevision     int64
	SeedHelperRetiredEvidence     workexecution.Input
	Observation                   change.PostgresReplicationSlotRecoveryObservation
	ObservationRevision           int64
	ObservationEvidence           workexecution.Input
	RetiredRevision               int64
	SlotAbsenceRevision           int64
	SlotAbsenceEvidence           workexecution.Input
	SeedStageRetiredRevision      int64
	observationActor              workexecution.Identity
	observationRecordedAt         time.Time
	retirement                    postgresReplicationSlotRetirementHistory
	seedStageRetirement           postgresReplicationSeedStageRetirementHistory
	seedHelperRetirement          postgresReplicationSeedHelperRetirementHistory
	seedHelperRemovedActor        workexecution.Identity
	seedHelperRemovedObservedAt   time.Time
	seedHelperRemovedRecordedAt   time.Time
	admittedSeedRetiredActor      workexecution.Identity
	admittedSeedRetiredObservedAt time.Time
	admittedSeedRetiredRecordedAt time.Time
	admittedSeedRetiredEvidence   workexecution.Input
	slotReceiptRecordedAt         time.Time
	attachedRecordedAt            time.Time
}

// ReadInterruptedPostgresReplicationSlot reopens one consumed Slot action after
// its initial dispatch window. An admitted Seed launch must have a verified
// removal receipt before this scope can be opened. The read grants no effects.
func (repository *Repository) ReadInterruptedPostgresReplicationSlot(
	ctx context.Context,
	ref AttemptRef,
	revision int64,
	actor workexecution.Identity,
	at time.Time,
) (InterruptedPostgresReplicationSlot, error) {
	var zero InterruptedPostgresReplicationSlot
	loaded, interrupted, err := repository.interruptedPostgresReplicationSlotContext(ctx, ref, revision, actor, at)
	if err != nil {
		return zero, err
	}
	if stage, selected, err := repository.readPostgresReplicationSlotAfterProtectedSourceTLS(
		ctx, ref, loaded, interrupted, at, postgresReplicationProtectedRecoveryAdmittedSeedStage); selected ||
		err != nil {
		return stage.InterruptedPostgresReplicationSlot, err
	}
	scope, err := repository.readPostgresReplicationSlotHistory(
		ctx,
		ref,
		loaded,
		actor,
		loaded.view.ExecutorRevision,
		at,
		false,
	)
	if err != nil {
		return zero, err
	}
	scope.Conditions, err = JoinPostgresCredentialReadConditions(interrupted.Conditions, scope.Conditions)
	if err != nil {
		return zero, err
	}
	return scope, nil
}

func (repository *Repository) interruptedPostgresReplicationSlotContext(ctx context.Context,
	ref AttemptRef, revision int64, actor workexecution.Identity, at time.Time,
) (snapshot, PostgresReplicationInterruption, error) {
	interrupted, err := repository.ReadPostgresReplicationInterruption(ctx, ref, revision, actor, at)
	if err != nil {
		return snapshot{}, PostgresReplicationInterruption{}, err
	}
	if interrupted.Phase != PostgresReplicationInterruptedVerifyCandidate || interrupted.GrantRevision <= 0 ||
		interrupted.GrantRevision != interrupted.CheckpointRevision || at.Before(interrupted.Forward.Deadline) {
		return snapshot{}, PostgresReplicationInterruption{}, invalidPostgresReplicationSlotRecovery()
	}
	loaded, err := repository.load(ctx, ref, revision)
	return loaded, interrupted, err
}

func (repository *Repository) readPostgresReplicationSlotHistory(ctx context.Context, ref AttemptRef, loaded snapshot,
	actor workexecution.Identity, executorRevision int64, at time.Time, allowBridgeCleanup bool,
) (InterruptedPostgresReplicationSlot, error) {
	var zero InterruptedPostgresReplicationSlot
	revision := loaded.view.Work.ReadRevision
	rows, err := repository.readExact(ctx, revision, postgresReplicationSeedLaunchKey(ref.WorkID))
	if err != nil {
		return zero, err
	}
	defer keyvalue.ClearValues(rows)
	if rows[0] != nil {
		stage, err := repository.readPostgresReplicationSlotAfterAdmittedSeed(
			ctx,
			ref,
			loaded,
			actor,
			executorRevision,
			at,
			allowBridgeCleanup,
		)
		return stage.InterruptedPostgresReplicationSlot, err
	}
	excluded := postgresReplicationPreparationAfterSlotKeys(ref.WorkID)
	excluded = append(
		excluded,
		postgresReplicationAdmittedSeedStageKey(ref.WorkID),
		postgresReplicationAdmittedSeedStageRetiredKey(ref.WorkID),
	)
	if !allowBridgeCleanup {
		excluded = append(excluded, postgresReplicationBridgeCleanupKeys(ref.WorkID)...)
	}
	result, err := repository.readOriginalPostgresReplicationSlotHistory(
		ctx,
		ref,
		loaded,
		actor,
		executorRevision,
		at,
		excluded,
	)
	if err != nil {
		return zero, err
	}
	helper, err := repository.readPostgresReplicationSeedHelperRetirementHistory(ctx, ref, revision, result, at)
	if err != nil {
		return zero, err
	}
	result.seedHelperRetirement, result.SeedHelperGrantRevision, result.Conditions = helper, helper.Grant.Revision, helper.Conditions
	result.SeedHelperRetiredRevision, result.SeedHelperRetiredEvidence = helper.RetiredRevision, helper.RetiredEvidence
	result.seedHelperRemovedActor = helper.Retired.Actor
	result.seedHelperRemovedObservedAt, result.seedHelperRemovedRecordedAt = helper.Retired.ObservedAt, helper.RecordedAt
	result, err = repository.readPostgresReplicationSlotDisposition(ctx, ref, revision, result, at)
	if err != nil {
		return zero, err
	}
	stage, err := repository.readPostgresReplicationSeedStageRetirementHistory(ctx, ref, revision, result, at)
	if err != nil {
		return zero, err
	}
	result.seedStageRetirement, result.SeedStageRetiredRevision, result.Conditions = stage, stage.RetiredRevision, stage.Conditions
	return result, nil
}

func (repository *Repository) readPostgresReplicationSlotAfterAdmittedSeed(
	ctx context.Context,
	ref AttemptRef,
	loaded snapshot,
	actor workexecution.Identity,
	executorRevision int64,
	at time.Time,
	allowBridgeCleanup bool,
) (InterruptedPostgresReplicationAdmittedSeedStage, error) {
	var zero InterruptedPostgresReplicationAdmittedSeedStage
	excluded := postgresReplicationPreparationAfterSeedKeys(ref.WorkID)
	if !allowBridgeCleanup {
		excluded = append(excluded, postgresReplicationBridgeCleanupKeys(ref.WorkID)...)
	}
	excluded = append(
		excluded,
		postgresReplicationSeedHelperRetirementKey(ref.WorkID),
		postgresReplicationSeedHelperRetiredKey(ref.WorkID),
		postgresReplicationSeedStageRetirementKey(ref.WorkID),
		postgresReplicationSeedStageRetiredKey(ref.WorkID),
	)
	result, err := repository.readOriginalPostgresReplicationSlotHistory(
		ctx,
		ref,
		loaded,
		actor,
		executorRevision,
		at,
		excluded,
	)
	if err != nil {
		return zero, err
	}
	if result.ReceiptRevision <= result.Grant.Revision || result.ReceiptEvidence.Validate() != nil {
		return zero, invalidPostgresReplicationSlotRecovery()
	}
	seed, err := repository.readAdmittedPostgresReplicationSeed(ctx, ref, loaded, result, at)
	if err != nil {
		return zero, err
	}
	return repository.readPostgresReplicationSlotAfterSeedRemoval(ctx, ref, loaded.view.Work.ReadRevision, seed, at)
}

func (repository *Repository) readPostgresReplicationSlotAfterSeedRemoval(
	ctx context.Context,
	ref AttemptRef,
	revision int64,
	seed InterruptedPostgresReplicationSeed,
	at time.Time,
) (InterruptedPostgresReplicationAdmittedSeedStage, error) {
	var zero InterruptedPostgresReplicationAdmittedSeedStage
	result := seed.InterruptedPostgresReplicationSlot
	removal, err := repository.readInterruptedAdmittedSeedRemoval(ctx, ref, revision, seed, at)
	if err != nil {
		return zero, err
	}
	if removal.RemovedRevision <= removal.Grant.Revision || removal.Grant.Revision <= removal.CustodyRevision ||
		removal.RemovedEvidence.Validate() != nil {
		return zero, invalidPostgresReplicationSlotRecovery()
	}
	result.AdmittedSeed, result.Conditions = true, removal.Conditions
	result.SeedHelperGrantRevision = removal.Grant.Revision
	result.SeedHelperRetiredRevision, result.SeedHelperRetiredEvidence = removal.RemovedRevision, removal.RemovedEvidence
	result.seedHelperRemovedActor = removal.Removed.Actor
	result.seedHelperRemovedObservedAt, result.seedHelperRemovedRecordedAt = removal.Removed.Observation.ObservedAt, removal.removedRecordedAt
	seed.InterruptedPostgresReplicationSlot, err = repository.readPostgresReplicationSlotDisposition(
		ctx,
		ref,
		revision,
		result,
		at,
	)
	if err != nil {
		return zero, err
	}
	return repository.readAdmittedSeedStageRetirementHistory(ctx, ref, revision, seed, at)
}

func (repository *Repository) readPostgresReplicationSlotDisposition(
	ctx context.Context,
	ref AttemptRef,
	revision int64,
	result InterruptedPostgresReplicationSlot,
	at time.Time,
) (InterruptedPostgresReplicationSlot, error) {
	var zero InterruptedPostgresReplicationSlot
	if err := repository.readInterruptedPostgresReplicationSlotObservation(ctx, ref, revision, &result, at); err != nil {
		return zero, err
	}
	retirement, err := repository.readPostgresReplicationSlotRetirementHistory(ctx, ref, revision, result, at)
	if err != nil {
		return zero, err
	}
	result.retirement, result.RetiredRevision, result.Conditions = retirement, retirement.RetiredRevision, retirement.Conditions
	slotAbsence := result.seedStageSlotAbsence()
	result.SlotAbsenceRevision, result.SlotAbsenceEvidence = slotAbsence.Revision, slotAbsence.Evidence
	return result, nil
}

func postgresReplicationBridgeCleanupKeys(workID string) []string {
	return []string{
		postgresReplicationBridgeAttachObservationKey(
			workID,
		), postgresReplicationBridgeDetachKey(workID), postgresReplicationBridgeDetachedKey(workID),
		postgresReplicationBridgeRetirementKey(
			workID,
		), postgresReplicationBridgeRetiredKey(workID), postgresReplicationBridgeSettlementKey(workID),
	}
}

func (repository *Repository) readOriginalPostgresReplicationSlotHistory(
	ctx context.Context,
	ref AttemptRef,
	loaded snapshot,
	actor workexecution.Identity,
	executorRevision int64,
	at time.Time,
	excluded []string,
) (InterruptedPostgresReplicationSlot, error) {
	var zero InterruptedPostgresReplicationSlot
	scope, bridge, err := repository.openPostgresReplicationInterruptedBridgeScope(ctx, ref, loaded)
	if err != nil {
		return zero, err
	}
	if at.Before(scope.Forward.Deadline) {
		return zero, invalidPostgresReplicationSlotRecovery()
	}
	revision := loaded.view.Work.ReadRevision
	keys := append(
		bridge.Keys[:],
		postgresReplicationSlotActionKey(ref.WorkID),
		postgresReplicationSlotReceiptKey(ref.WorkID),
	)
	keys = append(keys, excluded...)
	keys = append(keys, postgresReplicationEmptyPreparationKey(ref.WorkID), GrantKey(ref.WorkID, 1))
	rows, err := repository.readExact(ctx, revision, keys...)
	if err != nil {
		return zero, err
	}
	defer keyvalue.ClearValues(rows)
	guards := make([]keyvalue.Condition, len(keys))
	checkpoint := loaded.view.Checkpoint.Record
	parentIndex := len(keys) - 1
	parent, err := decode[storedGrant](grantKind, rows[parentIndex], keys[parentIndex], revision)
	if err != nil || rows[parentIndex].Version != 1 || rows[parentIndex].ModRevision != scope.VerifyCandidateRevision ||
		parent.Attempt != ref || parent.Effect != *scope.Cutover.Pending ||
		checkpoint.StageID != stageID(loaded.view.Work.Task.Task, change.VerifyCandidate) ||
		checkpoint.Evidence != evidence(rows[parentIndex].Value, scope.Cutover.Plan) {
		return zero, invalidPostgresReplicationSlotRecovery()
	}
	guards[parentIndex] = keyvalue.Condition{Key: keys[parentIndex], ModRevision: scope.VerifyCandidateRevision}
	actionIndex, receiptIndex := len(bridge.Keys), len(bridge.Keys)+1
	previous := scope.VerifyCandidateRevision
	for index, row := range rows[:parentIndex] {
		guards[index].Key = keys[index]
		if row == nil && index >= receiptIndex {
			continue
		}
		if row == nil || index > receiptIndex || row.Key != keys[index] || row.Version != 1 ||
			row.ModRevision <= previous || row.ModRevision >= executorRevision {
			return zero, invalidPostgresReplicationSlotRecovery()
		}
		guards[index].ModRevision = row.ModRevision
		previous = row.ModRevision
	}
	original := scope.Forward
	original.FinishedAt, original.Outcome, original.Result = nil, "", nil
	intent, err := change.NewPostgresReplicationSlotIntent(
		original,
		parent.Effect,
		bridge.Scope.Source,
		scope.Slot.AllocationNonce,
		scope.Slot.MaximumRetainedWALBytes,
	)
	if err != nil {
		return zero, err
	}
	bridge.Scope.Forward, bridge.Scope.SlotIntent = original, intent
	wal, err := repository.readPostgresReplicationWALPolicyHistory(ctx, bridge.Scope, revision, at)
	if err != nil {
		return zero, err
	}
	if wal.Grant.Revision != 0 && (wal.InstalledRevision == 0 || wal.InstalledRevision >= rows[0].ModRevision) {
		return zero, invalidPostgresReplicationSlotRecovery()
	}
	bridge.Scope.WALInstalledAt = wal.InstalledAt
	if err := bridge.openPostgresReplicationBridgeProgress(rows, revision, at); err != nil {
		return zero, err
	}
	action := rows[actionIndex]
	saved, err := decode[storedPostgresReplicationSlotAction](
		postgresReplicationSlotActionKind,
		action,
		keys[actionIndex],
		revision,
	)
	if err != nil || saved.Attempt != ref || saved.VerifyCandidateRevision != scope.VerifyCandidateRevision ||
		saved.ReviewRevision != scope.reviewRevision || saved.AttachedRevision != bridge.AttachedRevision ||
		saved.RecordedAt.After(at) ||
		!validHistoricalPostgresReplicationSlotPreflight(
			original,
			bridge.Scope.Deadline,
			intent,
			saved.Preflight,
			bridge.AttachedRecordedAt,
			saved.RecordedAt,
		) {
		return zero, invalidPostgresReplicationSlotRecovery()
	}
	grant := change.PostgresReplicationSlotGrant{
		Preflight:  saved.Preflight,
		Revision:   action.ModRevision,
		AdmittedAt: saved.RecordedAt,
		Replay:     true,
	}
	scope.Conditions, err = scope.joinReplicationCleanupConditions(scope.Conditions, guards, wal.Guards)
	if err != nil {
		return zero, err
	}
	scope.Create, scope.Created, scope.CreatedRevision = bridge.Create, bridge.Created, bridge.CreatedRevision
	scope.createdRecordedAt, scope.createdEvidence = bridge.CreatedRecordedAt, bridge.CreatedEvidence
	scope.executorRevision = executorRevision
	result := InterruptedPostgresReplicationSlot{PostgresReplicationBridgeRetirement: scope, Replacement: actor,
		Attach: bridge.Attach, Attached: bridge.Attached, AttachedRevision: bridge.AttachedRevision, AttachedEvidence: bridge.AttachedEvidence,
		attachedRecordedAt:              bridge.AttachedRecordedAt,
		PostgresReplicationSlotRecovery: change.PostgresReplicationSlotRecovery{Grant: grant},
		GrantEvidence:                   evidence(action.Value, scope.Cutover.Plan)}
	if receipt := rows[receiptIndex]; receipt != nil {
		stored, err := decode[storedPostgresReplicationSlotReceipt](
			postgresReplicationSlotReceiptKind,
			receipt,
			keys[receiptIndex],
			revision,
		)
		if err != nil || stored.Attempt != ref || stored.VerifyCandidateRevision != scope.VerifyCandidateRevision ||
			!stored.RecordedAt.Before(
				bridge.Scope.Deadline,
			) || !validPostgresReplicationSlotReceipt(stored.Report, grant, stored.RecordedAt) {
			return zero, invalidPostgresReplicationSlotRecovery()
		}
		result.Receipt, result.ReceiptRevision = stored.Report, receipt.ModRevision
		result.ReceiptEvidence = evidence(receipt.Value, scope.Cutover.Plan)
		result.slotReceiptRecordedAt = stored.RecordedAt
	}
	if err := result.PostgresReplicationSlotRecovery.Validate(); err != nil {
		return zero, err
	}
	return result, nil
}

func invalidPostgresReplicationSlotRecovery() error {
	return conflict(
		"PostgreSQL Slot recovery requires its expired original assignment, exact bridge and no later preparation authority",
	)
}
