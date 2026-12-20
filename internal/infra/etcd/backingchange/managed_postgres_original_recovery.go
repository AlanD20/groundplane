package backingchange

import (
	"context"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

type ManagedPostgresOriginalRecovery struct {
	Forward          workexecution.Attempt
	Plan             change.Plan
	Cutover          change.Cutover
	Authority        change.ManagedEndpointAuthority
	AuthorityInput   workexecution.Input
	Original         change.ManagedPostgresTopology
	Fenced           PostgresFencePresent
	Candidate        executionplan.DormantBackingCandidate
	VerifiedRevision int64
	CandidateGrant   int64
	FenceRevision    int64
	FenceShutdownAt  time.Time
	FenceExpiresAt   time.Time
	PhaseRevision    int64
	Inputs           InstanceInputs
	Conditions       []keyvalue.Condition
	process          [16]byte
	logicalPrivate   *postgresRetirementStoppedCheckpoint
}

// ReadManagedPostgresOriginalRecovery opens exact recovery authority after the
// original was fenced and while there is still no Docker start for the
// candidate. The original must remain stopped until independent retirement and
// original-start admissions are committed.
func (repository *Repository) ReadManagedPostgresOriginalRecovery(ctx context.Context, ref AttemptRef, revision int64,
	replacement workexecution.Identity,
) (ManagedPostgresOriginalRecovery, error) {
	loaded, err := repository.load(ctx, ref, revision)
	if err != nil {
		return ManagedPostgresOriginalRecovery{}, err
	}
	return repository.readManagedPostgresOriginalRecovery(ctx, ref, loaded, replacement)
}

func (repository *Repository) readManagedPostgresOriginalRecovery(ctx context.Context, ref AttemptRef, loaded snapshot,
	replacement workexecution.Identity,
) (ManagedPostgresOriginalRecovery, error) {
	var zero ManagedPostgresOriginalRecovery
	view, plan, cutover := loaded.view, loaded.state.Plan, loaded.state.Cutover
	attempt, checkpoint := view.Attempt.Attempt, view.Checkpoint
	if view.CurrentExecutor || !view.ActiveAttempt || view.ExecutorRevision <= 0 ||
		view.Work.Item.Item.Phase != workexecution.Running || view.Work.Task.Task.Action != workexecution.ActionRestore ||
		replacement.Validate() != nil || replacement.Executor != workexecution.Agent || replacement.HostID != ref.Executor.HostID ||
		replacement.Generation <= ref.Executor.Generation || attempt.StartedAt == nil || attempt.FinishedAt != nil ||
		plan.Mode != change.Managed || !plan.Operation.ReplacesFromRecoveryPoint() || plan.PriorRuntime == nil ||
		plan.RestoreArtifact == nil || checkpoint.Record == nil || checkpoint.Revision != loaded.stateRevision ||
		!managedPostgresOriginalRecoveryPhase(cutover, checkpoint.Record.Sequence) {
		return zero, conflict(
			"Managed PostgreSQL original recovery requires an interrupted, fenced restore before the candidate starts",
		)
	}
	revision := view.Work.ReadRevision
	executor, boundary, err := repository.readManagedPostgresOriginalRecoveryBoundary(ctx, ref, loaded, replacement)
	if err != nil {
		return zero, err
	}
	authority, reference, _, err := repository.loadManagedEndpointAuthority(ctx, ref, revision, loaded)
	if err != nil {
		return zero, err
	}
	inputs, inputGuards, err := repository.readSealedManagedPostgresInstanceInputs(ctx, ref, revision, loaded)
	if err != nil {
		return zero, err
	}
	keep := false
	defer func() {
		if !keep {
			clearInterruptedPostgresServingInputs(inputs)
		}
	}()
	original, err := executionplan.OpenManagedPostgresPredecessor(plan, authority, inputs.PriorRuntime)
	if err != nil {
		return zero, err
	}
	candidate, verified, err := repository.readSealedManagedPostgresVerifiedCandidate(ctx, ref, revision, loaded)
	if err != nil {
		return zero, err
	}
	fence, fenceRevision, fenceGuards, err := repository.readManagedPostgresRecoveryFence(
		ctx,
		ref,
		loaded,
		original,
		candidate.Observed,
	)
	if err != nil || fenceRevision <= verified.ReplayRevision || fenceRevision > checkpoint.Revision {
		return zero, conflict("Managed PostgreSQL original recovery requires the exact clean stopped predecessor")
	}
	shutdownAt, expiresAt, shutdownGuards, err := repository.readManagedPostgresOriginalFenceWindow(
		ctx,
		ref,
		loaded,
		original,
		fence,
		fenceRevision,
	)
	if err != nil {
		return zero, err
	}
	finalGuards, err := repository.readManagedPostgresOriginalRecoveryFinalData(
		ctx,
		ref,
		loaded,
		candidate.Observed,
		fenceRevision,
	)
	if err != nil {
		return zero, err
	}
	private, privateGuards, err := repository.readManagedOriginalLogicalPrivateStage(
		ctx, ref, loaded, authority, reference, candidate, inputs, fence.FinishedAt,
	)
	if err != nil {
		return zero, err
	}
	claims, err := repository.readPostgresCleanupResourceClaims(ctx, view.Work)
	if err != nil {
		return zero, err
	}
	guards, err := JoinPostgresCredentialReadConditions(
		verified.Change.Conditions,
		boundary,
		inputGuards,
		fenceGuards,
		shutdownGuards,
		finalGuards,
		claims,
		privateGuards,
	)
	if err != nil {
		return zero, err
	}
	guards, err = repository.readInstanceOwnerGuards(ctx, loaded, guards)
	if err != nil {
		return zero, err
	}
	keep = true
	return ManagedPostgresOriginalRecovery{
		Forward:          attempt,
		Plan:             plan,
		Cutover:          cutover,
		Authority:        authority,
		AuthorityInput:   reference,
		Original:         original,
		Fenced:           fence,
		Candidate:        candidate.Observed,
		VerifiedRevision: verified.ReplayRevision,
		CandidateGrant:   candidate.GrantRevision,
		FenceRevision:    fenceRevision,
		PhaseRevision:    checkpoint.Revision,
		FenceShutdownAt:  shutdownAt,
		FenceExpiresAt:   expiresAt,
		Inputs:           inputs,
		Conditions:       guards,
		process:          executor.ProcessGeneration,
		logicalPrivate:   private,
	}, nil
}

func (repository *Repository) readManagedOriginalLogicalPrivateStage(
	ctx context.Context,
	ref AttemptRef,
	loaded snapshot,
	authority change.ManagedEndpointAuthority,
	authorityInput workexecution.Input,
	candidate storedManagedPostgresVerifiedCandidate,
	inputs InstanceInputs,
	fenceFinishedAt time.Time,
) (*postgresRetirementStoppedCheckpoint, []keyvalue.Condition, error) {
	plan := loaded.state.Plan
	if plan.Operation != change.ReplaceWithDatabase {
		return nil, nil, nil
	}
	revision := loaded.view.Work.ReadRevision
	runtime, err := executionplan.OpenManagedPostgresPreparation(
		plan,
		authority,
		authorityInput,
		ref.Executor.HostID,
		inputs.Runtime,
	)
	if err != nil {
		return nil, nil, err
	}
	stopped, err := repository.readDormantCleanupCheckpoint(ctx, ref, loaded, candidate.GrantRevision,
		candidate.PlacementRevision, candidate.Observed, runtime, inputs, fenceFinishedAt)
	if err != nil {
		return nil, nil, err
	}
	dormant, err := repository.requireManagedPostgresLogicalDormant(
		ctx, ref.WorkID, revision, candidate.PlacementRevision, candidate.Observed,
	)
	if err != nil {
		return nil, nil, err
	}
	guards, err := keyvalue.MergeExactGuards(stopped.guards, dormant.Conditions)
	return &stopped, guards, err
}

func (repository *Repository) readManagedPostgresOriginalFenceWindow(
	ctx context.Context,
	ref AttemptRef,
	loaded snapshot,
	original change.ManagedPostgresTopology,
	fence PostgresFencePresent,
	fenceRevision int64,
) (time.Time, time.Time, []keyvalue.Condition, error) {
	var zero time.Time
	revision := loaded.view.Work.ReadRevision
	attempt := loaded.view.Attempt.Attempt
	takeoverKey := managedPostgresFenceShutdownKey(ref.WorkID)
	readbackKey := interruptedManagedPostgresFenceKey(ref.WorkID)
	rows, err := repository.readExact(ctx, revision, takeoverKey, readbackKey)
	if err != nil {
		return zero, zero, nil, err
	}
	defer keyvalue.ClearValues(rows)
	guard := keyvalue.Condition{Key: takeoverKey, ModRevision: rollbackOptionalRevision(rows[0])}
	if rows[0] == nil {
		if !executionplan.ValidManagedPostgresFenceWindow(attempt, fence.FinishedAt, zero, zero) {
			return zero, zero, nil, conflict("Managed PostgreSQL original fence occurred after its deadline")
		}
		return zero, zero, []keyvalue.Condition{guard}, nil
	}
	proof, err := decode[storedInterruptedManagedPostgresFence](
		interruptedManagedPostgresFenceKind,
		rows[1],
		readbackKey,
		revision,
	)
	if err != nil || rows[1].Version != 1 || rows[1].ModRevision != fenceRevision || proof.Attempt != ref ||
		proof.Readback.Request.Present == nil || *proof.Readback.Request.Present != fence {
		return zero, zero, nil, conflict("Managed PostgreSQL original recovery lost the replacement fence readback")
	}
	actions, err := repository.readPostgresFenceActions(
		ctx,
		ref,
		revision,
		proof.Readback.Request.GrantRevision,
		original.Primary,
		original.PrimaryStorage,
	)
	if err != nil {
		return zero, zero, nil, err
	}
	expiresAt, takeover, err := openManagedPostgresFenceShutdown(
		attempt,
		ref,
		*attempt.StartedAt,
		original.Primary,
		actions,
		rows[0],
		takeoverKey,
		revision,
	)
	if err != nil || takeover == nil || proof.Readback.ShutdownRevision != actions.ShutdownRevision ||
		!proof.Readback.ShutdownAt.Equal(actions.ShutdownAt) || !proof.Readback.ShutdownExpiresAt.Equal(expiresAt) ||
		!executionplan.ValidManagedPostgresFenceWindow(attempt, fence.FinishedAt, actions.ShutdownAt, expiresAt) {
		return zero, zero, nil, conflict(
			"Managed PostgreSQL original fence differs from its replacement shutdown window",
		)
	}
	guards := append(actions.Conditions, guard, keyvalue.Condition{Key: readbackKey, ModRevision: fenceRevision})
	return actions.ShutdownAt, expiresAt, guards, nil
}

func managedPostgresOriginalRecoveryPhase(cutover change.Cutover, sequence uint64) bool {
	if len(cutover.Receipts) < 2 || cutover.Receipts[0].Effect.Step != change.VerifyCandidate ||
		cutover.Receipts[1].Effect.Step != change.FenceOriginal {
		return false
	}
	switch sequence {
	case 4:
		return len(cutover.Receipts) == 2 && cutover.Pending == nil
	case 5:
		return len(cutover.Receipts) == 2 && cutover.Pending != nil &&
			cutover.Pending.Step == change.VerifyFinalData && cutover.Pending.Sequence == 3
	case 6:
		return len(cutover.Receipts) == 3 && cutover.Receipts[2].Effect.Step == change.VerifyFinalData &&
			cutover.Pending == nil
	case 7:
		return len(cutover.Receipts) == 3 && cutover.Receipts[2].Effect.Step == change.VerifyFinalData &&
			cutover.Pending != nil &&
			cutover.Pending.Step == change.EnableCandidate &&
			cutover.Pending.Sequence == 4
	default:
		return false
	}
}

func (repository *Repository) readManagedPostgresRecoveryFence(ctx context.Context, ref AttemptRef, loaded snapshot,
	original change.ManagedPostgresTopology, candidate executionplan.DormantBackingCandidate,
) (PostgresFencePresent, int64, []keyvalue.Condition, error) {
	var zero PostgresFencePresent
	revision, native := loaded.view.Work.ReadRevision, loaded.state.Cutover.Receipts[1]
	fence, recorded, guards, err := readPostgresRestoreEvidence[storedPostgresFenceReceipt](
		ctx,
		repository,
		ref,
		revision,
		native,
		postgresFenceReceiptKey(ref.WorkID),
		postgresFenceReceiptKind,
	)
	if err != nil {
		return zero, 0, nil, err
	}
	if fence.Attempt != ref || fence.Request.Present == nil || fence.Request.Absence != nil ||
		fence.Request.Present.Storage != original.PrimaryStorage || native.FinalCommit != (workexecution.Input{}) {
		return zero, 0, nil, conflict("Managed PostgreSQL original recovery has no exact predecessor fence")
	}
	actions, err := repository.readPostgresFenceActions(
		ctx,
		ref,
		revision,
		fence.Request.GrantRevision,
		original.Primary,
		original.PrimaryStorage,
	)
	if err != nil {
		return zero, 0, nil, err
	}
	if actions.DisabledRevision != fence.DisabledRevision || actions.ShutdownRevision != fence.ShutdownRevision ||
		actions.ShutdownRevision <= 0 || actions.ShutdownRevision >= recorded ||
		validatePostgresFencePresent(
			fence.Request,
			original.Primary,
			candidate,
			actions,
			*loaded.view.Attempt.Attempt.StartedAt,
		) != nil {
		return zero, 0, nil, conflict("Managed PostgreSQL original recovery lost its exact shutdown authority")
	}
	return *fence.Request.Present, recorded, append(guards, actions.Conditions...), nil
}

func (repository *Repository) readManagedPostgresOriginalRecoveryFinalData(
	ctx context.Context,
	ref AttemptRef,
	loaded snapshot,
	candidate executionplan.DormantBackingCandidate,
	fenceRevision int64,
) ([]keyvalue.Condition, error) {
	cutover := loaded.state.Cutover
	if len(cutover.Receipts) < 3 {
		return nil, nil
	}
	final, recorded, guards, err := readPostgresRestoreEvidence[storedPostgresFinalData](
		ctx,
		repository,
		ref,
		loaded.view.Work.ReadRevision,
		cutover.Receipts[2],
		postgresFinalDataKey(ref.WorkID),
		postgresFinalDataKind,
	)
	if err != nil {
		return nil, err
	}
	if final.Attempt != ref || final.Request.Candidate != candidate ||
		final.Request.Artifact != *loaded.state.Plan.RestoreArtifact ||
		final.FenceProof != cutover.Receipts[1].Proof ||
		recorded <= fenceRevision ||
		recorded > loaded.stateRevision ||
		cutover.Pending != nil &&
			(cutover.Pending.After != cutover.Receipts[2].Proof || cutover.Pending.Target != cutover.Receipts[0].Observed) {
		return nil, conflict("Managed PostgreSQL original recovery differs from its final-data boundary")
	}
	return guards, nil
}

func (repository *Repository) readManagedPostgresOriginalRecoveryBoundary(
	ctx context.Context,
	ref AttemptRef,
	loaded snapshot,
	replacement workexecution.Identity,
) (workqueue.ExecutorRecord, []keyvalue.Condition, error) {
	var executor workqueue.ExecutorRecord
	revision, workID := loaded.view.Work.ReadRevision, ref.WorkID
	executorKey := workqueue.ExecutorKey(replacement)
	keys := []string{
		executorKey,
		postgresCandidateStartKey(workID),
		ReceiptKey(workID, 4),
		postgresCandidateEnabledKey(workID),
		GrantKey(workID, 5),
		ReceiptKey(workID, 5),
		GrantKey(workID, 6),
		ReceiptKey(workID, 6),
		postgresServingKey(workID),
		PostgresServingPublicationKey(workID),
	}
	keys = append(keys, managedPostgresEndpointEffectKeys(workID)...)
	sequence := loaded.view.Checkpoint.Record.Sequence
	if sequence < 7 {
		keys = append(keys, GrantKey(workID, 4))
	}
	if sequence < 6 {
		keys = append(keys, ReceiptKey(workID, 3), postgresFinalDataKey(workID))
	}
	if sequence < 5 {
		keys = append(keys, GrantKey(workID, 3))
	}
	rows, err := repository.readExact(ctx, revision, keys...)
	if err != nil {
		return executor, nil, err
	}
	defer keyvalue.ClearValues(rows)
	executor, err = openPostgresCleanupExecutor(rows[0], executorKey, loaded.view.ExecutorRevision, replacement)
	if err != nil {
		return executor, nil, err
	}
	guards := []keyvalue.Condition{{Key: executorKey, ModRevision: loaded.view.ExecutorRevision}}
	for index, row := range rows[1:] {
		if row != nil {
			return executor, nil, conflict(
				"Managed PostgreSQL original recovery cannot override a candidate start or later effect",
			)
		}
		guards = append(guards, keyvalue.Condition{Key: keys[index+1]})
	}
	if pending := loaded.state.Cutover.Pending; pending != nil {
		// load has verified that the checkpoint, state and exact native grant
		// were co-committed. Keep the grant in the compare set as well.
		guards = append(
			guards,
			keyvalue.Condition{Key: GrantKey(workID, pending.Sequence), ModRevision: loaded.stateRevision},
		)
	}
	return executor, guards, nil
}
