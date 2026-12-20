package backingchange

import (
	"context"
	"slices"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
)

type InterruptedPostgresReplicationEndpoint struct {
	Start      InterruptedPostgresReplicationServingStart
	Activation PreparedPostgresReplicationEnableCandidate
	Conditions []keyvalue.Condition
	guards     []keyvalue.Condition
	stage      interruptedPostgresActivationReadStage
}

type interruptedReplicationEndpointBoundary uint8

const (
	interruptedReplicationSwitch interruptedReplicationEndpointBoundary = iota
	interruptedReplicationServing
	interruptedReplicationRetirement
	interruptedReplicationRestartPolicy
)

func (repository *Repository) ReadInterruptedPostgresReplicationDirectEndpoint(ctx context.Context,
	ref AttemptRef, revision int64, actor workexecution.Identity, at time.Time,
) (InterruptedPostgresReplicationEndpoint, error) {
	scope, err := repository.ReadInterruptedPostgresReplicationEndpoint(ctx, ref, revision, actor, at)
	if err != nil {
		return InterruptedPostgresReplicationEndpoint{}, err
	}
	if scope.stage != interruptedPostgresThroughDirectEndpoint {
		return InterruptedPostgresReplicationEndpoint{}, invalidPostgresReplicationDirectEndpoint()
	}
	return scope, nil
}

func (repository *Repository) ReadInterruptedPostgresReplicationEndpoint(ctx context.Context,
	ref AttemptRef, revision int64, actor workexecution.Identity, at time.Time,
) (InterruptedPostgresReplicationEndpoint, error) {
	return repository.readInterruptedPostgresReplicationEndpoint(
		ctx,
		ref,
		revision,
		actor,
		at,
		interruptedReplicationSwitch,
	)
}

func (repository *Repository) readInterruptedPostgresReplicationEndpoint(
	ctx context.Context,
	ref AttemptRef,
	revision int64,
	actor workexecution.Identity,
	at time.Time,
	boundary interruptedReplicationEndpointBoundary,
) (InterruptedPostgresReplicationEndpoint, error) {
	var zero InterruptedPostgresReplicationEndpoint
	loaded, err := repository.load(ctx, ref, revision)
	if err != nil {
		return zero, err
	}
	stage := interruptedPostgresThroughDirectEndpoint
	switch {
	case boundary == interruptedReplicationRestartPolicy && loaded.state.Plan.Mode == change.Managed:
		stage = interruptedPostgresThroughManagedRestartPolicy
	case boundary == interruptedReplicationRestartPolicy:
		stage = interruptedPostgresThroughDirectRestartPolicy
	case boundary == interruptedReplicationRetirement && loaded.state.Plan.Mode == change.Managed:
		stage = interruptedPostgresThroughManagedRetirement
	case boundary == interruptedReplicationRetirement:
		stage = interruptedPostgresThroughDirectRetirement
	case boundary == interruptedReplicationServing && loaded.state.Plan.Mode == change.Managed:
		stage = interruptedPostgresThroughManagedServing
	case boundary == interruptedReplicationServing:
		stage = interruptedPostgresThroughDirectServing
	case loaded.state.Plan.Mode == change.Managed:
		stage = interruptedPostgresThroughManagedEndpoint
	}
	start, err := repository.readInterruptedPostgresReplicationServingStart(ctx, ref, revision, actor, at, stage)
	if err != nil {
		return zero, err
	}
	active, guards, err := repository.readInterruptedPostgresReplicationEndpointAuthority(ctx, ref, loaded, at)
	if err != nil {
		return zero, err
	}
	if start.ObservationRevision <= start.Grant.Revision || active.ReplayRevision <= start.ObservationRevision ||
		active.Started != start.Observation || active.Created != start.Create.Observation ||
		active.Receipt.Proof != start.ObservationEvidence || at.Before(start.Grant.ExpiresAt) {
		return zero, invalidPostgresReplicationDirectEndpoint()
	}
	guards, err = joinPostgresCredentialReadConditionsWithin(
		keyvalue.MaximumDirectPostgresRestoreOperationsPerArm, start.Conditions, guards,
	)
	if err != nil {
		return zero, err
	}
	return InterruptedPostgresReplicationEndpoint{
		Start: start, Activation: active, Conditions: guards, guards: slices.Clone(guards), stage: stage,
	}, nil
}

func (repository *Repository) readInterruptedPostgresReplicationEndpointAuthority(ctx context.Context,
	ref AttemptRef, loaded snapshot, at time.Time,
) (PreparedPostgresReplicationEnableCandidate, []keyvalue.Condition, error) {
	revision := loaded.view.Work.ReadRevision
	if loaded.state.Plan.Mode == change.Direct {
		return repository.readPostgresReplicationDirectEndpointAuthority(ctx, ref, revision, loaded, at)
	}
	var zero PreparedPostgresReplicationEnableCandidate
	active, err := repository.readPostgresReplicationEnabledServing(ctx, ref, revision, loaded, at)
	if err != nil {
		return zero, nil, err
	}
	authority, _, guard, err := repository.loadManagedEndpointAuthority(ctx, ref, revision, loaded)
	if err != nil {
		return zero, nil, err
	}
	cutover := loaded.state.Cutover
	// Later checkpoints already carry the switch receipt. Reconstruct the
	// effect only at the boundary immediately before its grant.
	if len(cutover.Receipts) == 4 && cutover.Pending == nil {
		cutover, err = cutover.Begin(loaded.state.Plan)
		if err != nil {
			return zero, nil, err
		}
	}
	effect, err := managedEndpointEffect(cutover, authority)
	if err != nil {
		return zero, nil, err
	}
	runtime, runtimeGuards, err := repository.readPublishedPostgresReplicationRuntimeInput(ctx, ref, revision, loaded)
	if err != nil {
		return zero, nil, err
	}
	defer clear(runtime.GetCompose().GetCanonicalYaml())
	if err := validateManagedPostgresReplicationSwitch(active, runtime, authority, effect); err != nil {
		return zero, nil, err
	}
	guards, err := JoinPostgresCredentialReadConditions(
		active.Change.Conditions,
		runtimeGuards,
		[]keyvalue.Condition{guard},
	)
	return active, guards, err
}

func (repository *Repository) ConfirmInterruptedPostgresReplicationEndpointDelivery(ctx context.Context,
	scope InterruptedPostgresReplicationEndpoint, session []keyvalue.Condition,
) error {
	if scope.Activation.ReplayRevision <= scope.Start.ObservationRevision ||
		!slices.Equal(scope.Conditions, scope.guards) {
		return invalidPostgresReplicationDirectEndpoint()
	}
	guards, err := joinPostgresCredentialReadConditionsWithin(
		keyvalue.MaximumDirectPostgresRestoreOperationsPerArm, scope.Conditions, session,
	)
	if err != nil {
		return err
	}
	return repository.confirmGrantReplay(ctx, guards, keyvalue.MaximumDirectPostgresRestoreOperationsPerArm)
}

func (repository *Repository) ReadInterruptedPostgresReplicationEndpointInput(ctx context.Context,
	ref AttemptRef, revision int64, scope InterruptedPostgresReplicationEndpoint,
) (InterruptedPostgresReplicationServingCreateInput, error) {
	return repository.readInterruptedPostgresReplicationServingInput(ctx, ref, revision, scope.Start.Create,
		scope.guards, scope.stage)
}

func (repository *Repository) ConfirmInterruptedPostgresReplicationEndpointInput(ctx context.Context,
	input InterruptedPostgresReplicationServingCreateInput, session []keyvalue.Condition, phase ...[]keyvalue.Condition,
) error {
	if input.seal.stage < interruptedPostgresThroughDirectEndpoint ||
		input.seal.stage > interruptedPostgresThroughManagedRestartPolicy {
		return invalidPostgresReplicationDirectEndpoint()
	}
	return repository.confirmInterruptedPostgresReplicationServingInput(
		ctx,
		input,
		session,
		input.seal.stage,
		phase...,
	)
}

type interruptedPromotionBoundary struct {
	cutover    change.Cutover
	revision   int64
	proof      workexecution.Input
	recordedAt time.Time
	guards     []keyvalue.Condition
}

// Open the unchanged Enable grant at the current revision, even after the
// live checkpoint has advanced and etcd has compacted the original revision.
func (repository *Repository) interruptedPromotionEnableBoundary(
	ctx context.Context, ref AttemptRef, loaded snapshot, interrupted PostgresReplicationInterruption,
	stage interruptedPostgresActivationReadStage, at time.Time,
) (interruptedPromotionBoundary, error) {
	var zero interruptedPromotionBoundary
	cutover, checkpoint := loaded.state.Cutover, loaded.view.Checkpoint.Record
	if checkpoint == nil || loaded.view.Work.Item.Item.Phase != workexecution.Running {
		return zero, invalidPostgresReplicationPrivatePromotion()
	}
	if stage < interruptedPostgresThroughDirectEndpoint {
		if interrupted.Phase != PostgresReplicationInterruptedEnableCandidate || interrupted.GrantRevision <= 0 ||
			interrupted.GrantRevision != interrupted.CheckpointRevision || loaded.stateRevision != interrupted.GrantRevision ||
			len(cutover.Receipts) != 3 || cutover.Pending == nil || cutover.Pending.Step != change.EnableCandidate ||
			checkpoint.Sequence != 7 || checkpoint.StageID != stageID(loaded.view.Work.Task.Task, change.EnableCandidate) {
			return zero, invalidPostgresReplicationPrivatePromotion()
		}
		return interruptedPromotionBoundary{cutover: cutover, revision: interrupted.GrantRevision,
			proof: checkpoint.Evidence, recordedAt: checkpoint.RecordedAt}, nil
	}
	phase, count, firstSequence := PostgresReplicationInterruptedSwitchEndpoint, 4, uint64(8)
	if stage >= interruptedPostgresThroughDirectServing {
		phase, count, firstSequence = PostgresReplicationInterruptedVerifyServing, 5, 10
	}
	if stage >= interruptedPostgresThroughDirectRetirement {
		phase, count, firstSequence = PostgresReplicationInterruptedRetireOriginal, 6, 12
		if checkpoint.Sequence != firstSequence {
			return zero, invalidPostgresReplicationPrivatePromotion()
		}
	}
	if stage >= interruptedPostgresThroughDirectRestartPolicy {
		phase = PostgresReplicationInterruptedRestartPolicy
	}
	if interrupted.Phase != phase || len(cutover.Receipts) != count ||
		checkpoint.Sequence < firstSequence || checkpoint.Sequence > firstSequence+1 {
		return zero, invalidPostgresReplicationPrivatePromotion()
	}
	revision := loaded.view.Work.ReadRevision
	active, err := repository.readPostgresReplicationEnabledServing(ctx, ref, revision, loaded, at)
	if err != nil {
		return zero, err
	}
	previous := change.Cutover{Plan: cutover.Plan, Receipts: cutover.Receipts[:3]}
	progress, err := previous.Begin(loaded.state.Plan)
	if err != nil || progress.Pending == nil || *progress.Pending != active.Receipt.Effect {
		return zero, invalidPostgresReplicationPrivatePromotion()
	}
	key := GrantKey(ref.WorkID, 4)
	rows, err := repository.readExact(ctx, revision, key)
	if err != nil {
		return zero, err
	}
	defer keyvalue.ClearValues(rows)
	if rows[0] == nil || rows[0].Version != 1 || rows[0].ModRevision != active.EnableRevision {
		return zero, invalidPostgresReplicationPrivatePromotion()
	}
	return interruptedPromotionBoundary{cutover: progress, revision: active.EnableRevision,
		proof: evidence(
			rows[0].Value,
			cutover.Plan,
		), recordedAt: active.EnableRecordedAt, guards: active.Change.Conditions}, nil
}
