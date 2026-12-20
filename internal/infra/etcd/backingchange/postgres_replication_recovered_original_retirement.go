package backingchange

import (
	"context"
	"slices"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/recordcodec"
)

type InterruptedPostgresReplicationOriginalRetirement struct {
	Forward        workexecution.Attempt
	Plan           change.Plan
	Cutover        change.Cutover
	ServingReceipt change.Receipt
	Basis          executionplan.PostgresReplicationOriginalRetirementBasis
	Activation     PreparedPostgresReplicationEnableCandidate
	Grant          *executionplan.PostgresReplicationOriginalRetirementGrant
	Conditions     []keyvalue.Condition
	guards         []keyvalue.Condition
}

type recoveredPostgresRetirementBasis struct {
	InterruptedPostgresReplicationOriginalRetirement
	loaded snapshot
}

func (repository *Repository) ReadInterruptedPostgresReplicationOriginalRetirement(ctx context.Context,
	ref AttemptRef, revision int64, actor workexecution.Identity, at time.Time,
) (InterruptedPostgresReplicationOriginalRetirement, error) {
	basis, err := repository.readRecoveredPostgresRetirementBasis(ctx, ref, revision, actor, at, false)
	return basis.InterruptedPostgresReplicationOriginalRetirement, err
}

func (repository *Repository) readRecoveredPostgresRetirementBasis(ctx context.Context, ref AttemptRef, revision int64,
	actor workexecution.Identity, at time.Time, allowCommitted bool,
) (recoveredPostgresRetirementBasis, error) {
	var zero recoveredPostgresRetirementBasis
	interrupted, err := repository.ReadPostgresReplicationInterruption(ctx, ref, revision, actor, at)
	if err != nil {
		return zero, err
	}
	if (!allowCommitted && interrupted.Phase != PostgresReplicationInterruptedRetireOriginal) ||
		at.Before(interrupted.Forward.Deadline) {
		return zero, invalidPostgresReplicationOriginalRetirement()
	}
	loaded, err := repository.load(ctx, ref, revision)
	if err != nil {
		return zero, err
	}
	plan, cutover := loaded.state.Plan, loaded.state.Cutover
	checkpoint := loaded.view.Checkpoint
	if plan.Operation != change.ChangeRuntime || len(cutover.Receipts) != 6 || cutover.Pending != nil ||
		checkpoint.Record == nil || checkpoint.Record.Sequence != 12 || checkpoint.Revision != loaded.stateRevision ||
		loaded.view.Work.Item.Item.Phase != workexecution.Running || at.Before(checkpoint.Record.RecordedAt) {
		return zero, invalidPostgresReplicationOriginalRetirement()
	}
	serving, servedAt, servingGuards, err := repository.readRecoveredPostgresRetirementVerifiedServing(
		ctx,
		ref,
		loaded,
		at,
	)
	if err != nil {
		return zero, err
	}
	active, err := repository.readPostgresReplicationEnabledServing(ctx, ref, revision, loaded, at)
	if err != nil {
		return zero, err
	}
	if active.startedCandidate() != serving.Candidate || active.ReplayRevision >= servedAt {
		return zero, invalidPostgresReplicationOriginalRetirement()
	}
	cutoff, err := repository.readInterruptedPostgresReplayCutoff(ctx, ref, loaded, actor, at)
	if err != nil {
		return zero, err
	}
	basis := executionplan.PostgresReplicationOriginalRetirementBasis{ServingRevision: servedAt,
		ServingProof: cutover.Receipts[5].Proof, Serving: serving, Fence: cutoff.WriterFence.Isolation}
	if basis.Validate() != nil {
		return zero, invalidPostgresReplicationOriginalRetirement()
	}
	guards, err := repository.recoveredPostgresRetirementGuards(ctx, loaded, interrupted.Conditions,
		servingGuards, active.Change.Conditions, cutoff.Conditions)
	if err != nil {
		return zero, err
	}
	admission, err := repository.readRecoveredPostgresRetirementGrant(ctx, ref, loaded, basis, guards, at)
	if err != nil {
		return zero, err
	}
	result := InterruptedPostgresReplicationOriginalRetirement{
		Forward:        interrupted.Forward,
		Plan:           plan,
		Cutover:        cutover,
		ServingReceipt: cutover.Receipts[5],
		Basis:          basis,
		Activation:     active,
		Conditions:     admission.Change.Conditions,
		guards:         slices.Clone(admission.Change.Conditions),
	}
	if !admission.Absent {
		result.Grant = &admission.Grant
	}
	return recoveredPostgresRetirementBasis{
		InterruptedPostgresReplicationOriginalRetirement: result,
		loaded: loaded,
	}, nil
}

func (repository *Repository) recoveredPostgresRetirementGuards(ctx context.Context,
	loaded snapshot, groups ...[]keyvalue.Condition,
) ([]keyvalue.Condition, error) {
	locks, publication, err := repository.readLocks(ctx, loaded)
	if err != nil {
		return nil, err
	}
	reservations, err := repository.readReservations(ctx, loaded, publication)
	if err != nil {
		return nil, err
	}
	bridge, err := repository.preparePostgresReplicationReviewedBridgeRelease(ctx, loaded)
	if err != nil {
		return nil, err
	}
	keyvalue.ClearMutationValues(bridge.Mutations)
	return joinPostgresCredentialReadConditionsWithin(keyvalue.MaximumDirectPostgresRestoreOperationsPerArm,
		append(groups, locks, reservations, bridge.Conditions)...)
}

func validRecoveredPostgresRetirementTiming(admitted, expires time.Time, loaded snapshot, at time.Time) bool {
	return recordcodec.IsCanonicalUTC(admitted) && recordcodec.IsCanonicalUTC(expires) &&
		!admitted.Before(loaded.view.Attempt.Attempt.Deadline) && !admitted.After(at) &&
		expires.Sub(admitted) == executionplan.PostgresReplicationOriginalRetirementWindow
}
