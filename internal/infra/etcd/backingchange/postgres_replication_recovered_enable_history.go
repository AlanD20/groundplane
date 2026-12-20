package backingchange

import (
	"context"
	"slices"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
)

type InterruptedPostgresReplicationEnableCandidate struct {
	InterruptedPostgresReplicationReplay
	EnableStage      change.Cutover
	Enable           change.Effect
	Replay           PostgresReplicationReplayReport
	ReplayReceipt    change.Receipt
	ReplayRevision   int64
	ReplayEvidence   workexecution.Input
	ReplayRecordedAt time.Time
}

// ReadInterruptedPostgresReplicationEnableCandidate opens the committed final
// replay and exact private standby before the candidate can be promoted.
// The proposed next effect carries no native grant or host authority.
func (repository *Repository) ReadInterruptedPostgresReplicationEnableCandidate(ctx context.Context,
	ref AttemptRef, revision int64, actor workexecution.Identity, at time.Time,
) (InterruptedPostgresReplicationEnableCandidate, error) {
	var zero InterruptedPostgresReplicationEnableCandidate
	interrupted, err := repository.ReadPostgresReplicationInterruption(ctx, ref, revision, actor, at)
	if err != nil {
		return zero, err
	}
	if interrupted.Phase != PostgresReplicationInterruptedEnableCandidate || interrupted.GrantRevision != 0 ||
		interrupted.ReceiptRevision <= 0 || interrupted.ReceiptRevision != interrupted.CheckpointRevision ||
		at.Before(interrupted.Forward.Deadline) {
		return zero, invalidInterruptedPostgresReplicationEnableCandidate()
	}
	loaded, err := repository.load(ctx, ref, revision)
	if err != nil {
		return zero, err
	}
	checkpoint, cutover := loaded.view.Checkpoint.Record, loaded.state.Cutover
	if len(cutover.Receipts) != 3 || cutover.Pending != nil || checkpoint == nil || checkpoint.Sequence != 6 ||
		checkpoint.StageID != stageID(loaded.view.Work.Task.Task, change.VerifyFinalData) ||
		loaded.view.Work.Item.Item.Phase != workexecution.Running || loaded.stateRevision != interrupted.ReceiptRevision {
		return zero, invalidInterruptedPostgresReplicationEnableCandidate()
	}
	base, err := repository.readInterruptedPostgresReplayCutoff(ctx, ref, loaded, actor, at)
	if err != nil {
		return zero, err
	}
	result, err := repository.openInterruptedEnableReplay(
		ctx,
		ref,
		loaded,
		base,
		interrupted.ReceiptRevision,
		at,
		false,
	)
	if err != nil {
		return zero, err
	}
	result.EnableStage, err = cutover.Begin(loaded.state.Plan)
	if err != nil || result.EnableStage.Pending == nil || result.EnableStage.Pending.Step != change.EnableCandidate ||
		result.EnableStage.Pending.Sequence != 4 {
		return zero, invalidInterruptedPostgresReplicationEnableCandidate()
	}
	result.Enable = *result.EnableStage.Pending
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
	later, err := repository.readInterruptedReplayLaterAbsences(ctx, ref, revision, actor)
	if err != nil {
		return zero, err
	}
	result.Conditions, err = joinPostgresCredentialReadConditionsWithin(
		keyvalue.MaximumDirectPostgresRestoreOperationsPerArm,
		result.Conditions,
		interrupted.Conditions,
		locks,
		reservations,
		bridge.Conditions,
		later,
	)
	if err != nil {
		return zero, err
	}
	result.deliveryGuards = slices.Clone(result.Conditions)
	return result, nil
}

func (repository *Repository) openInterruptedEnableReplay(ctx context.Context, ref AttemptRef, loaded snapshot,
	base InterruptedPostgresReplicationReplay, receiptRevision int64, at time.Time, activated bool,
) (InterruptedPostgresReplicationEnableCandidate, error) {
	var zero InterruptedPostgresReplicationEnableCandidate
	revision := loaded.view.Work.ReadRevision
	keys := []string{GrantKey(ref.WorkID, 3), ReceiptKey(ref.WorkID, 3), postgresReplicationReplayKey(ref.WorkID)}
	rows, err := repository.readExact(ctx, revision, keys...)
	if err != nil {
		return zero, err
	}
	defer keyvalue.ClearValues(rows)
	for index, row := range rows {
		if row == nil || row.Key != keys[index] || row.Version != 1 {
			return zero, invalidInterruptedPostgresReplicationEnableCandidate()
		}
	}
	grantRevision := rows[0].ModRevision
	if grantRevision <= base.CutoffRevision || grantRevision >= receiptRevision ||
		rows[1].ModRevision != receiptRevision ||
		rows[2].ModRevision != receiptRevision {
		return zero, invalidInterruptedPostgresReplicationEnableCandidate()
	}
	grant, err := decode[storedGrant](grantKind, rows[0], keys[0], revision)
	if err != nil || base.Stage.Pending == nil || grant != (storedGrant{Attempt: ref, Effect: *base.Stage.Pending}) {
		return zero, invalidInterruptedPostgresReplicationEnableCandidate()
	}
	checkpoint := loaded.view.Checkpoint.Record
	if checkpoint == nil || !activated && checkpoint.Sequence != 6 && checkpoint.Sequence != 7 ||
		checkpoint.Sequence == 6 && evidence(rows[1].Value, base.Stage.Plan) != checkpoint.Evidence {
		return zero, invalidInterruptedPostgresReplicationEnableCandidate()
	}
	replayed, err := repository.PreparePostgresReplicationReplay(
		ctx,
		ref,
		revision,
		base.WriterFence.FenceRevision,
		grantRevision,
		nil,
		at,
	)
	if err != nil {
		return zero, err
	}
	if replayed.ReplayRevision != receiptRevision || len(replayed.Change.Mutations) != 0 {
		keyvalue.ClearMutationValues(replayed.Change.Mutations)
		return zero, invalidInterruptedPostgresReplicationEnableCandidate()
	}
	body, err := decode[storedPostgresReplicationReplay](postgresReplicationReplayKind, rows[2], keys[2], revision)
	receipt := loaded.state.Cutover.Receipts[2]
	if err != nil || body.Attempt != ref || body.GrantRevision != grantRevision ||
		checkpoint.Sequence == 6 && !body.RecordedAt.Equal(checkpoint.RecordedAt) ||
		checkpoint.Sequence >= 7 && body.RecordedAt.After(checkpoint.RecordedAt) ||
		body.Report.Reference != replayed.Evidence || body.Report.Reference != receipt.Proof ||
		body.Report.CutoffRevision != base.CutoffRevision || body.Report.CutoffEvidence != base.CutoffEvidence {
		return zero, invalidInterruptedPostgresReplicationEnableCandidate()
	}
	base.GrantRevision, base.GrantEvidence = grantRevision, evidence(rows[0].Value, base.Stage.Plan)
	base.Conditions, err = joinPostgresCredentialReadConditionsWithin(
		keyvalue.MaximumDirectPostgresRestoreOperationsPerArm,
		base.Conditions,
		replayed.Change.Conditions,
		[]keyvalue.Condition{{Key: keys[0], ModRevision: grantRevision},
			{Key: keys[1], ModRevision: receiptRevision}, {Key: keys[2], ModRevision: receiptRevision}},
	)
	if err != nil {
		return zero, err
	}
	return InterruptedPostgresReplicationEnableCandidate{
		InterruptedPostgresReplicationReplay: base,
		Replay:                               body.Report,
		ReplayReceipt:                        receipt,
		ReplayRevision:                       receiptRevision,
		ReplayEvidence:                       replayed.Evidence,
		ReplayRecordedAt:                     body.RecordedAt,
	}, nil
}

// ConfirmInterruptedPostgresReplicationEnableCandidateDelivery checks the
// exact read-only boundary, including the absence of an activation grant.
func (repository *Repository) ConfirmInterruptedPostgresReplicationEnableCandidateDelivery(ctx context.Context,
	scope InterruptedPostgresReplicationEnableCandidate, session []keyvalue.Condition,
) error {
	workID := scope.WriterFence.Forward.WorkItemID
	if scope.Enable.Step != change.EnableCandidate || scope.ReplayRevision <= scope.GrantRevision ||
		scope.EnableStage.Pending == nil || *scope.EnableStage.Pending != scope.Enable ||
		!slices.Equal(scope.Conditions, scope.deliveryGuards) ||
		!slices.Contains(scope.deliveryGuards, keyvalue.Condition{Key: GrantKey(workID, 4)}) ||
		!slices.Contains(
			scope.deliveryGuards,
			keyvalue.Condition{Key: postgresReplicationReplayKey(workID), ModRevision: scope.ReplayRevision},
		) {
		return invalidInterruptedPostgresReplicationEnableCandidate()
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

func invalidInterruptedPostgresReplicationEnableCandidate() error {
	return conflict(
		"PostgreSQL candidate activation recovery requires the exact durable final-data receipt before promotion",
	)
}
