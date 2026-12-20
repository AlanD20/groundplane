package backingchange

import (
	"context"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
)

func (repository *Repository) readInterruptedWriterFenceStandbySeed(
	ctx context.Context,
	ref AttemptRef,
	loaded snapshot,
	scope InterruptedPostgresReplicationWriterFence,
	review PostgresReplicationAssignmentSnapshot,
	at time.Time,
) (InterruptedPostgresReplicationSeed, error) {
	var zero InterruptedPostgresReplicationSeed
	revision := loaded.view.Work.ReadRevision
	verified := scope.Standby.Standby
	source, err := validatePostgresReplicationSlotReview(scope.Plan, review.Slot)
	if err != nil {
		return zero, err
	}
	bridgeRef, err := review.Bridge.Reference(scope.Forward, source)
	if err != nil {
		return zero, err
	}
	intent, err := change.NewPostgresReplicationSlotIntent(scope.Forward, scope.Standby.Receipt.Effect, source,
		review.Slot.AllocationNonce, review.Slot.MaximumRetainedWALBytes)
	if err != nil {
		return zero, err
	}
	deadline := minPostgresReplicationBridgeDeadline(scope.Forward.Deadline, loaded.view.Work.Task.Task.Deadline)
	bridge := postgresReplicationBridgeProgress{
		Keys: postgresReplicationBridgeKeys(ref.WorkID),
		Scope: postgresReplicationBridgeScope{
			Attempt:                 ref,
			Forward:                 scope.Forward,
			SlotIntent:              intent,
			VerifyCandidateRevision: verified.VerifyCandidateRevision,
			ReviewRevision:          review.PublicationRevision,
			Source:                  source,
			Topology:                review.Bridge,
			Ref:                     bridgeRef,
			VerifiedAt:              *scope.Forward.StartedAt,
			Deadline:                deadline,
			Guards:                  review.Conditions,
		},
	}
	wal, err := repository.readPostgresReplicationWALPolicyHistory(ctx, bridge.Scope, revision, at)
	if err != nil {
		return zero, err
	}
	if wal.Grant.Revision > 0 && wal.InstalledRevision == 0 {
		return zero, invalidInterruptedPostgresReplicationWriterFence()
	}
	bridge.Scope.WALInstalledAt = wal.InstalledAt
	keys := append(
		bridge.Keys[:],
		postgresReplicationSlotActionKey(ref.WorkID),
		postgresReplicationSlotReceiptKey(ref.WorkID),
	)
	rows, err := repository.readExact(ctx, revision, keys...)
	if err != nil {
		return zero, err
	}
	defer keyvalue.ClearValues(rows)
	guards := make([]keyvalue.Condition, len(keys))
	previous := max(verified.VerifyCandidateRevision, wal.InstalledRevision)
	for index, row := range rows {
		if row == nil || row.Key != keys[index] || row.Version != 1 || row.ModRevision <= previous ||
			row.ModRevision >= verified.Preparation.SeedReceiptRevision {
			return zero, invalidInterruptedPostgresReplicationWriterFence()
		}
		guards[index] = keyvalue.Condition{Key: keys[index], ModRevision: row.ModRevision}
		previous = row.ModRevision
	}
	if err := bridge.openPostgresReplicationBridgeProgress(rows, revision, at); err != nil {
		return zero, err
	}
	guards, err = JoinPostgresCredentialReadConditions(wal.Guards, guards)
	if err != nil {
		return zero, err
	}
	ledger := PostgresReplicationBridgeRetirement{
		Forward:                 scope.Forward,
		Plan:                    scope.Plan,
		Cutover:                 scope.Cutover,
		VerifyCandidateRevision: verified.VerifyCandidateRevision,
		Slot:                    review.Slot,
		Topology:                review.Bridge,
		Create:                  bridge.Create,
		Created:                 bridge.Created,
		CreatedRevision:         bridge.CreatedRevision,
		Conditions:              guards,
		executorRevision:        scope.executorRevision,
		reviewRevision:          review.PublicationRevision,
		createdRecordedAt:       bridge.CreatedRecordedAt,
		createdEvidence:         bridge.CreatedEvidence,
	}
	slot, err := openInterruptedWriterFenceStandbySlot(ref, revision, scope, ledger, bridge, rows[4], rows[5], at)
	if err != nil {
		return zero, err
	}
	seed, err := repository.readInterruptedPostgresReplicationSeedLaunch(ctx, ref, loaded, slot, at)
	if err != nil {
		return zero, err
	}
	if seed.SeedReceiptRevision != verified.Preparation.SeedReceiptRevision ||
		seed.SeedReceiptEvidence != verified.Preparation.Seed {
		return zero, invalidInterruptedPostgresReplicationWriterFence()
	}
	return seed, nil
}

func openInterruptedWriterFenceStandbySlot(
	ref AttemptRef,
	revision int64,
	scope InterruptedPostgresReplicationWriterFence,
	ledger PostgresReplicationBridgeRetirement,
	bridge postgresReplicationBridgeProgress,
	action, receipt *keyvalue.KeyValue,
	at time.Time,
) (InterruptedPostgresReplicationSlot, error) {
	var zero InterruptedPostgresReplicationSlot
	saved, err := decode[storedPostgresReplicationSlotAction](
		postgresReplicationSlotActionKind,
		action,
		action.Key,
		revision,
	)
	if err != nil || saved.Attempt != ref || saved.VerifyCandidateRevision != ledger.VerifyCandidateRevision ||
		saved.ReviewRevision != ledger.reviewRevision || saved.AttachedRevision != bridge.AttachedRevision || saved.RecordedAt.After(at) ||
		!validHistoricalPostgresReplicationSlotPreflight(scope.Forward, bridge.Scope.Deadline, bridge.Scope.SlotIntent,
			saved.Preflight, bridge.AttachedRecordedAt, saved.RecordedAt) {
		return zero, invalidInterruptedPostgresReplicationWriterFence()
	}
	grant := change.PostgresReplicationSlotGrant{
		Preflight:  saved.Preflight,
		Revision:   action.ModRevision,
		AdmittedAt: saved.RecordedAt,
		Replay:     true,
	}
	observed, err := decode[storedPostgresReplicationSlotReceipt](
		postgresReplicationSlotReceiptKind,
		receipt,
		receipt.Key,
		revision,
	)
	if err != nil || observed.Attempt != ref || observed.VerifyCandidateRevision != ledger.VerifyCandidateRevision ||
		!observed.RecordedAt.Before(
			bridge.Scope.Deadline,
		) || !validPostgresReplicationSlotReceipt(observed.Report, grant, observed.RecordedAt) ||
		observed.Report.Intent.Slot != scope.Standby.Standby.Slot || observed.Report.Source != scope.Standby.Standby.SourceFloor {
		return zero, invalidInterruptedPostgresReplicationWriterFence()
	}
	result := InterruptedPostgresReplicationSlot{
		PostgresReplicationBridgeRetirement: ledger,
		Replacement:                         scope.Replacement,
		PostgresReplicationSlotRecovery: change.PostgresReplicationSlotRecovery{
			Grant:           grant,
			Receipt:         observed.Report,
			ReceiptRevision: receipt.ModRevision,
		},
		Attach:           bridge.Attach,
		Attached:         bridge.Attached,
		AttachedRevision: bridge.AttachedRevision,
		AttachedEvidence: bridge.AttachedEvidence,
		GrantEvidence: evidence(
			action.Value,
			ledger.Cutover.Plan,
		),
		ReceiptEvidence:       evidence(receipt.Value, ledger.Cutover.Plan),
		slotReceiptRecordedAt: observed.RecordedAt,
		attachedRecordedAt:    bridge.AttachedRecordedAt,
	}
	if result.PostgresReplicationSlotRecovery.Validate() != nil {
		return zero, invalidInterruptedPostgresReplicationWriterFence()
	}
	return result, nil
}
