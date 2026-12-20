package backingchange

import (
	"context"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
)

type InterruptedPostgresReplicationSeed struct {
	InterruptedPostgresReplicationSlot
	Binding               PostgresReplicationSeedBinding
	Launch                change.PostgresReplicationSeedLaunch
	LaunchRevision        int64
	LaunchRecordedAt      time.Time
	LaunchEvidence        workexecution.Input
	SeedReceipt           change.PostgresReplicationSeedReceipt
	SeedReceiptRevision   int64
	SeedReceiptRecordedAt time.Time
	SeedReceiptEvidence   workexecution.Input
	Observation           change.PostgresReplicationSeedObservation
	ObservationRevision   int64
	ObservationEvidence   workexecution.Input
	ObservationRecordedAt time.Time
	StopClaimed           bool
	RemovalClaimed        bool
}

// ReadInterruptedPostgresReplicationSeed selects the exact admitted Seed
// helper and its optional forward receipt after the original dispatch window.
// The replacement can observe only. No protected setup or cleanup can race it.
func (repository *Repository) ReadInterruptedPostgresReplicationSeed(
	ctx context.Context,
	ref AttemptRef,
	revision int64,
	actor workexecution.Identity,
	at time.Time,
) (InterruptedPostgresReplicationSeed, error) {
	var zero InterruptedPostgresReplicationSeed
	interrupted, err := repository.ReadPostgresReplicationInterruption(ctx, ref, revision, actor, at)
	if err != nil {
		return zero, err
	}
	if interrupted.Phase != PostgresReplicationInterruptedVerifyCandidate || interrupted.GrantRevision <= 0 ||
		interrupted.GrantRevision != interrupted.CheckpointRevision || at.Before(interrupted.Forward.Deadline) {
		return zero, invalidPostgresReplicationSeedRecovery()
	}
	loaded, err := repository.load(ctx, ref, revision)
	if err != nil {
		return zero, err
	}
	tlsRetiredRevision, err := repository.readProtectedSourceTLSRetiredRevision(ctx, ref, revision)
	if err != nil {
		return zero, err
	}
	if tlsRetiredRevision > 0 {
		return repository.readInterruptedPostgresReplicationSeedAfterTLS(
			ctx,
			ref,
			loaded,
			interrupted,
			tlsRetiredRevision,
			at,
			postgresReplicationProtectedRecoverySeed,
		)
	}
	excluded := postgresReplicationPreparationAfterSeedKeys(ref.WorkID)
	excluded = append(excluded, postgresReplicationSlotCleanupKeys(ref.WorkID)...)
	excluded = append(excluded, postgresReplicationBridgeCleanupKeys(ref.WorkID)...)
	slot, err := repository.readOriginalPostgresReplicationSlotHistory(
		ctx,
		ref,
		loaded,
		actor,
		loaded.view.ExecutorRevision,
		at,
		excluded,
	)
	if err != nil {
		return zero, err
	}
	if slot.ReceiptRevision <= slot.Grant.Revision || slot.ReceiptEvidence.Validate() != nil {
		return zero, invalidPostgresReplicationSeedRecovery()
	}
	slot.Conditions, err = JoinPostgresCredentialReadConditions(interrupted.Conditions, slot.Conditions)
	if err != nil {
		return zero, err
	}
	return repository.readAdmittedPostgresReplicationSeed(ctx, ref, loaded, slot, at)
}

func (repository *Repository) readAdmittedPostgresReplicationSeed(ctx context.Context, ref AttemptRef, loaded snapshot,
	slot InterruptedPostgresReplicationSlot, at time.Time,
) (InterruptedPostgresReplicationSeed, error) {
	var zero InterruptedPostgresReplicationSeed
	revision := loaded.view.Work.ReadRevision
	result, err := repository.readInterruptedPostgresReplicationSeedLaunch(ctx, ref, loaded, slot, at)
	if err != nil {
		return zero, err
	}
	return repository.bindInterruptedPostgresReplicationSeedObservations(ctx, ref, revision, result, at)
}

func (repository *Repository) bindInterruptedPostgresReplicationSeedObservations(
	ctx context.Context,
	ref AttemptRef,
	revision int64,
	result InterruptedPostgresReplicationSeed,
	at time.Time,
) (InterruptedPostgresReplicationSeed, error) {
	var zero InterruptedPostgresReplicationSeed
	if err := repository.readInterruptedPostgresReplicationSeedObservation(ctx, ref, revision, &result, at); err != nil {
		return zero, err
	}
	if err := repository.bindInterruptedPostgresReplicationSeedCustodyGuards(ctx, ref.WorkID, revision, &result); err != nil {
		return zero, err
	}
	result.Binding.Conditions = result.Conditions
	return result, nil
}

func (repository *Repository) bindInterruptedPostgresReplicationSeedCustodyGuards(ctx context.Context, workID string,
	revision int64, scope *InterruptedPostgresReplicationSeed,
) error {
	keys := postgresReplicationAdmittedSeedCustodyKeys(workID)
	rows, err := repository.readExact(ctx, revision, keys...)
	if err != nil {
		return err
	}
	defer keyvalue.ClearValues(rows)
	guards := make([]keyvalue.Condition, len(keys))
	for i, key := range keys {
		guards[i].Key = key
		if rows[i] != nil {
			guards[i].ModRevision = rows[i].ModRevision
		}
	}
	scope.StopClaimed = rows[0] != nil || rows[1] != nil
	scope.RemovalClaimed = rows[2] != nil || rows[3] != nil
	if scope.StopClaimed && (rows[0] == nil || scope.SeedReceiptRevision != 0) {
		return invalidPostgresReplicationSeedStop()
	}
	if rows[3] != nil && rows[2] == nil {
		return invalidPostgresReplicationAdmittedSeedRemoval()
	}
	scope.Conditions, err = scope.joinReplicationCleanupConditions(scope.Conditions, guards)
	return err
}

func postgresReplicationAdmittedSeedCustodyKeys(workID string) []string {
	return []string{postgresReplicationSeedStopKey(workID), postgresReplicationSeedStoppedKey(workID),
		postgresReplicationAdmittedSeedRemovalKey(workID), postgresReplicationAdmittedSeedRemovedKey(workID)}
}

func (repository *Repository) readInterruptedPostgresReplicationSeedLaunch(
	ctx context.Context,
	ref AttemptRef,
	loaded snapshot,
	slot InterruptedPostgresReplicationSlot,
	at time.Time,
) (InterruptedPostgresReplicationSeed, error) {
	var zero InterruptedPostgresReplicationSeed
	revision := loaded.view.Work.ReadRevision
	rows, err := repository.readExact(
		ctx,
		revision,
		postgresReplicationSeedLaunchKey(ref.WorkID),
		postgresReplicationSeedReceiptKey(ref.WorkID),
	)
	if err != nil {
		return zero, err
	}
	defer keyvalue.ClearValues(rows)
	launchRow, receiptRow := rows[0], rows[1]
	if launchRow == nil || launchRow.ModRevision <= slot.ReceiptRevision ||
		launchRow.ModRevision >= slot.executorRevision ||
		receiptRow != nil &&
			(receiptRow.ModRevision <= launchRow.ModRevision || receiptRow.ModRevision >= slot.executorRevision) {
		return zero, invalidPostgresReplicationSeedRecovery()
	}
	binding := slot.seedBinding()
	launch, err := preparePostgresReplicationSeedLaunch(
		ref,
		revision,
		slot.VerifyCandidateRevision,
		binding,
		launchRow,
		nil,
		at,
	)
	if err != nil {
		return zero, err
	}
	deadline := minPostgresReplicationBridgeDeadline(slot.Forward.Deadline, loaded.view.Work.Task.Task.Deadline)
	if launch.ReplayRevision != launchRow.ModRevision || len(launch.Change.Mutations) != 0 ||
		!launch.RecordedAt.Before(deadline) {
		return zero, invalidPostgresReplicationSeedRecovery()
	}
	slot.Conditions = launch.Change.Conditions
	result := InterruptedPostgresReplicationSeed{InterruptedPostgresReplicationSlot: slot, Binding: binding,
		Launch: launch.Launch, LaunchRevision: launch.ReplayRevision, LaunchRecordedAt: launch.RecordedAt,
		LaunchEvidence: evidence(launchRow.Value, slot.Cutover.Plan)}
	if receiptRow == nil {
		result.Conditions, err = JoinPostgresCredentialReadConditions(
			result.Conditions,
			[]keyvalue.Condition{{Key: postgresReplicationSeedReceiptKey(ref.WorkID)}},
		)
		if err != nil {
			return zero, err
		}
	} else {
		receipt, err := preparePostgresReplicationSeedReceipt(ref, revision, slot.VerifyCandidateRevision, binding.Source.Storage, launch, receiptRow, nil, at)
		if err != nil {
			return zero, err
		}
		if receipt.ReplayRevision != receiptRow.ModRevision || len(receipt.Change.Mutations) != 0 || !receipt.RecordedAt.Before(deadline) {
			return zero, invalidPostgresReplicationSeedRecovery()
		}
		result.SeedReceipt, result.SeedReceiptRevision, result.SeedReceiptRecordedAt, result.SeedReceiptEvidence =
			receipt.Receipt, receipt.ReplayRevision, receipt.RecordedAt, receipt.Evidence
		result.Conditions = receipt.Change.Conditions
	}
	return result, nil
}

func (scope InterruptedPostgresReplicationSlot) seedBinding() PostgresReplicationSeedBinding {
	effect := scope.Receipt.Intent.Effect
	return PostgresReplicationSeedBinding{SlotReceipt: scope.Receipt, SlotReceiptRevision: scope.ReceiptRevision,
		SlotReceiptEvidence: scope.ReceiptEvidence, SlotReceiptRecordedAt: scope.slotReceiptRecordedAt,
		Source: scope.Slot.Source, Tools: scope.Slot.SeedTools,
		CandidateInput: effect.CandidateInput, CandidateVolume: effect.Target.VolumeID, Conditions: scope.Conditions}
}

func invalidPostgresReplicationSeedRecovery() error {
	return conflict(
		"PostgreSQL Seed recovery requires its expired original assignment, exact admitted helper and no later preparation authority",
	)
}
