package backingchange

import (
	"context"
	"slices"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/networkreservations"
)

type InterruptedPostgresReplicationReplay struct {
	WriterFence      InterruptedPostgresReplicationWriterFence
	Stage            change.Cutover
	Cutoff           PostgresReplicationCutoffReport
	CutoffRevision   int64
	CutoffEvidence   workexecution.Input
	GrantRevision    int64
	GrantEvidence    workexecution.Input
	GrantRecordedAt  time.Time
	Conditions       []keyvalue.Condition
	cutoffRecordedAt time.Time
	deliveryGuards   []keyvalue.Condition
}

// ReadInterruptedPostgresReplicationReplay opens the original cutoff and
// candidate while VerifyFinalData remains pending or has not yet been granted.
func (repository *Repository) ReadInterruptedPostgresReplicationReplay(ctx context.Context,
	ref AttemptRef, revision int64, actor workexecution.Identity, at time.Time,
) (InterruptedPostgresReplicationReplay, error) {
	var zero InterruptedPostgresReplicationReplay
	interrupted, err := repository.ReadPostgresReplicationInterruption(ctx, ref, revision, actor, at)
	if err != nil {
		return zero, err
	}
	if interrupted.Phase != PostgresReplicationInterruptedVerifyFinalData || at.Before(interrupted.Forward.Deadline) {
		return zero, invalidInterruptedPostgresReplicationReplay()
	}
	loaded, err := repository.load(ctx, ref, revision)
	if err != nil {
		return zero, err
	}
	checkpoint, current := loaded.view.Checkpoint.Record, loaded.state.Cutover
	pending := interrupted.GrantRevision > 0
	if len(current.Receipts) != 2 || checkpoint == nil || loaded.view.Work.Item.Item.Phase != workexecution.Running ||
		pending != (current.Pending != nil) || pending && (checkpoint.Sequence != 5 ||
		checkpoint.StageID != stageID(loaded.view.Work.Task.Task, change.VerifyFinalData) ||
		interrupted.GrantRevision != interrupted.CheckpointRevision) || !pending && (checkpoint.Sequence != 4 ||
		checkpoint.StageID != stageID(loaded.view.Work.Task.Task, change.FenceOriginal) ||
		interrupted.ReceiptRevision != interrupted.CheckpointRevision) {
		return zero, invalidInterruptedPostgresReplicationReplay()
	}
	scope, err := repository.readInterruptedPostgresReplayCutoff(ctx, ref, loaded, actor, at)
	if err != nil {
		return zero, err
	}
	if pending && (scope.Stage.Pending == nil || *scope.Stage.Pending != *current.Pending) ||
		!pending &&
			scope.CutoffRevision != interrupted.ReceiptRevision || checkpoint.RecordedAt.Before(scope.cutoffRecordedAt) {
		return zero, invalidInterruptedPostgresReplicationReplay()
	}
	grantKey := GrantKey(ref.WorkID, 3)
	keys := []string{grantKey, ReceiptKey(ref.WorkID, 3), postgresReplicationReplayKey(ref.WorkID)}
	rows, err := repository.readExact(ctx, revision, keys...)
	if err != nil {
		return zero, err
	}
	defer keyvalue.ClearValues(rows)
	if rows[1] != nil || rows[2] != nil || pending != (rows[0] != nil) {
		return zero, invalidInterruptedPostgresReplicationReplay()
	}
	if pending {
		grant, err := decode[storedGrant](grantKind, rows[0], grantKey, revision)
		if err != nil || rows[0].Version != 1 || rows[0].ModRevision <= scope.CutoffRevision ||
			rows[0].ModRevision != interrupted.GrantRevision || grant != (storedGrant{Attempt: ref, Effect: *scope.Stage.Pending}) ||
			evidence(rows[0].Value, scope.Stage.Plan) != checkpoint.Evidence {
			return zero, invalidInterruptedPostgresReplicationReplay()
		}
		scope.GrantRevision, scope.GrantEvidence, scope.GrantRecordedAt = rows[0].ModRevision, checkpoint.Evidence, checkpoint.RecordedAt
	}
	locks, published, err := repository.readLocks(ctx, loaded)
	if err != nil {
		return zero, err
	}
	reservations, err := repository.readReservations(ctx, loaded, published)
	if err != nil {
		return zero, err
	}
	bridge, err := networkreservations.NewPlanner(repository.store).PreparePostgresReplicationBridgeRelease(
		ctx, ref.WorkID, scope.WriterFence.BridgeReview, revision)
	if err != nil {
		return zero, err
	}
	keyvalue.ClearMutationValues(bridge.Mutations)
	phase, err := repository.readInterruptedReplayLaterAbsences(ctx, ref, revision, actor)
	if err != nil {
		return zero, err
	}
	scope.Conditions, err = joinPostgresCredentialReadConditionsWithin(
		keyvalue.MaximumDirectPostgresRestoreOperationsPerArm,
		scope.Conditions,
		interrupted.Conditions,
		locks,
		reservations,
		bridge.Conditions,
		phase,
		[]keyvalue.Condition{{Key: grantKey, ModRevision: scope.GrantRevision}, {Key: keys[1]}, {Key: keys[2]}},
	)
	if err != nil {
		return zero, err
	}
	scope.deliveryGuards = slices.Clone(scope.Conditions)
	return scope, nil
}

func (repository *Repository) readInterruptedReplayLaterAbsences(ctx context.Context,
	ref AttemptRef, revision int64, actor workexecution.Identity,
) ([]keyvalue.Condition, error) {
	workID := ref.WorkID
	keys := interruptedPostgresReplicationWriterFenceExclusions(workID, actor)
	keys = slices.DeleteFunc(keys, func(key string) bool {
		return key == GrantKey(workID, 3) || key == ReceiptKey(workID, 2) || key == ReceiptKey(workID, 3) ||
			key == postgresReplicationCutoffKey(workID) || key == postgresReplicationReplayKey(workID)
	})
	keys = append(keys, managedPostgresEndpointEffectKeys(workID)...)
	return repository.requirePostgresReplicationProtectedSetupAbsence(ctx, revision, nil, keys...)
}

func (repository *Repository) readInterruptedPostgresReplayCutoff(ctx context.Context, ref AttemptRef, loaded snapshot,
	actor workexecution.Identity, at time.Time,
) (InterruptedPostgresReplicationReplay, error) {
	var zero InterruptedPostgresReplicationReplay
	cutover, plan, revision := loaded.state.Cutover, loaded.state.Plan, loaded.view.Work.ReadRevision
	if len(cutover.Receipts) < 2 {
		return zero, invalidInterruptedPostgresReplicationReplay()
	}
	stage, err := (change.Cutover{Plan: cutover.Plan, Receipts: cutover.Receipts[:2]}).Begin(plan)
	if err != nil || stage.Pending == nil || stage.Pending.Step != change.VerifyFinalData {
		return zero, invalidInterruptedPostgresReplicationReplay()
	}
	key := postgresReplicationCutoffKey(ref.WorkID)
	rows, err := repository.readExact(ctx, revision, key)
	if err != nil {
		return zero, err
	}
	defer keyvalue.ClearValues(rows)
	stored, err := decode[storedPostgresReplicationCutoff](postgresReplicationCutoffKind, rows[0], key, revision)
	if err != nil || rows[0].Version != 1 || stored.Attempt != ref || stored.FenceRevision <= 0 {
		return zero, invalidInterruptedPostgresReplicationReplay()
	}
	cutoff, err := repository.PreparePostgresReplicationCutoff(ctx, ref, revision, stored.FenceRevision, nil, at)
	if err != nil {
		return zero, err
	}
	if cutoff.ReplayRevision != rows[0].ModRevision || cutoff.Receipt != cutover.Receipts[1] ||
		cutoff.Report.Reference != stage.Pending.FinalCommit || cutoff.recordedAt.IsZero() {
		return zero, invalidInterruptedPostgresReplicationReplay()
	}
	fence, err := repository.readInterruptedReplayFenceBundle(ctx, ref, loaded, cutoff, actor, at)
	if err != nil {
		return zero, err
	}
	return InterruptedPostgresReplicationReplay{
		WriterFence:      fence,
		Stage:            stage,
		Cutoff:           cutoff.Report,
		CutoffRevision:   cutoff.ReplayRevision,
		CutoffEvidence:   cutoff.Report.Reference,
		cutoffRecordedAt: cutoff.recordedAt,
		Conditions:       fence.Conditions,
	}, nil
}

func (repository *Repository) readInterruptedReplayFenceBundle(ctx context.Context, ref AttemptRef, loaded snapshot,
	cutoff PreparedPostgresReplicationCutoff, actor workexecution.Identity, at time.Time,
) (InterruptedPostgresReplicationWriterFence, error) {
	var zero InterruptedPostgresReplicationWriterFence
	var fence InterruptedPostgresReplicationWriterFence
	if cutoff.recoveryFence != nil {
		fence = *cutoff.recoveryFence
	} else {
		var err error
		fence, err = repository.openForwardReplayFenceBundle(ctx, ref, loaded, cutoff, at)
		if err != nil {
			return zero, err
		}
	}
	fence.Replacement = actor
	fence.executorRevision = loaded.view.ExecutorRevision
	fence.Conditions = cutoff.Change.Conditions
	if err := repository.readInterruptedWriterFenceStandbyBundle(ctx, ref, loaded, &fence, at); err != nil {
		return zero, err
	}
	return fence, nil
}

func (repository *Repository) openForwardReplayFenceBundle(ctx context.Context, ref AttemptRef, loaded snapshot,
	cutoff PreparedPostgresReplicationCutoff, at time.Time,
) (InterruptedPostgresReplicationWriterFence, error) {
	var zero InterruptedPostgresReplicationWriterFence
	drain, cutover := cutoff.forwardDrain, loaded.state.Cutover
	standby, err := repository.readPostgresReplicationVerifiedStandby(ctx, ref, loaded, at)
	if err != nil {
		return zero, err
	}
	original, err := (change.Cutover{Plan: cutover.Plan, Receipts: cutover.Receipts[:1]}).Begin(loaded.state.Plan)
	if err != nil || original.Pending == nil || *original.Pending != cutoff.Receipt.Effect ||
		drain.ReplayRevision <= 0 {
		return zero, invalidInterruptedPostgresReplicationReplay()
	}
	intent := drain.Isolation.Observation.Intent
	revision, workID := loaded.view.Work.ReadRevision, ref.WorkID
	keys := []string{
		GrantKey(workID, 2),
		postgresReplicationWriterFenceKey(workID),
		postgresReplicationWriterDrainKey(workID),
	}
	rows, err := repository.readExact(ctx, revision, keys...)
	if err != nil {
		return zero, err
	}
	defer keyvalue.ClearValues(rows)
	grantRevision := int64(0)
	if drain.Grant != nil {
		grantRevision = drain.Grant.Revision
	}
	for index, mod := range []int64{intent.FenceRevision, drain.Isolation.Grant.Revision, grantRevision} {
		if !keyvalue.ConditionMatchesRead(keyvalue.Condition{Key: keys[index], ModRevision: mod}, rows[index]) ||
			rows[index] != nil && rows[index].Version != 1 {
			return zero, invalidInterruptedPostgresReplicationReplay()
		}
	}
	fence := InterruptedPostgresReplicationWriterFence{
		Forward:       loaded.view.Attempt.Attempt,
		Plan:          loaded.state.Plan,
		Cutover:       original,
		Standby:       standby,
		Intent:        intent,
		FenceRevision: intent.FenceRevision,
		FenceEvidence: evidence(
			rows[0].Value,
			cutover.Plan,
		),
		Grant:               drain.Isolation.Grant,
		GrantEvidence:       evidence(rows[1].Value, cutover.Plan),
		Isolation:           drain.Isolation.Observation,
		IsolationRevision:   drain.Isolation.ReplayRevision,
		IsolationEvidence:   drain.Isolation.Evidence,
		IsolationRecordedAt: drain.Isolation.RecordedAt,
		DrainGrant:          drain.Grant,
		Drain:               drain.Observation,
		DrainRevision:       drain.ReplayRevision,
		DrainEvidence:       drain.Evidence,
		DrainRecordedAt:     drain.RecordedAt,
	}
	if rows[2] != nil {
		fence.DrainGrantEvidence = evidence(rows[2].Value, cutover.Plan)
	}
	return fence, nil
}

func invalidInterruptedPostgresReplicationReplay() error {
	return conflict("PostgreSQL final-data recovery requires the exact durable cutoff and unchanged private standby")
}
