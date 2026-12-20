package backingchange

import (
	"bytes"
	"context"
	"slices"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

type storedPostgresReplicationRecoveredCutoff struct {
	Actor            workexecution.Identity                      `json:"actor"`
	ExecutorRevision int64                                       `json:"executor_revision"`
	Basis            postgresReplicationWriterFenceRecoveryBasis `json:"basis"`
	ScopeSHA256      string                                      `json:"scope_sha256"`
}

type PreparedInterruptedPostgresReplicationCutoff struct {
	Change         workqueue.Change
	Receipt        change.Receipt
	Report         change.PostgresReplicationWriterFenceRecoveryCutoff
	Evidence       workexecution.Input
	ReplayRevision int64
	seal           postgresRecoveredCutoffSeal
}

type postgresRecoveredCutoffSeal struct {
	guards         []keyvalue.Condition
	digests        []workexecution.Input
	receipt        change.Receipt
	report         change.PostgresReplicationWriterFenceRecoveryCutoff
	evidence       workexecution.Input
	replayRevision int64
	ref            AttemptRef
}

func (prepared *PreparedInterruptedPostgresReplicationCutoff) sealCutoff(ref AttemptRef) {
	seal := postgresRecoveredCutoffSeal{guards: slices.Clone(prepared.Change.Conditions),
		receipt: prepared.Receipt, report: prepared.Report, evidence: prepared.Evidence, replayRevision: prepared.ReplayRevision, ref: ref}
	seal.report.Proof = bytes.Clone(prepared.Report.Proof)
	for _, mutation := range prepared.Change.Mutations {
		seal.digests = append(seal.digests, evidence(mutation.Value, prepared.Receipt.Effect.Plan))
	}
	prepared.seal = seal
}

// ConfirmInterruptedPostgresReplicationCutoffDelivery guards read-only cutoff
// capture after the original isolation and replacement writer census agree.
func (repository *Repository) ConfirmInterruptedPostgresReplicationCutoffDelivery(ctx context.Context,
	scope InterruptedPostgresReplicationWriterFence, session []keyvalue.Condition,
) error {
	if !scope.readyForRecoveredCutoff() || !slices.Equal(scope.Conditions, scope.deliveryGuards) {
		return invalidInterruptedPostgresReplicationWriterFence()
	}
	guards, err := joinPostgresCredentialReadConditionsWithin(
		keyvalue.MaximumDirectPostgresRestoreOperationsPerArm, scope.Conditions, session)
	if err != nil {
		return err
	}
	return repository.confirmGrantReplay(ctx, guards, keyvalue.MaximumDirectPostgresRestoreOperationsPerArm)
}

func (scope InterruptedPostgresReplicationWriterFence) readyForRecoveredCutoff() bool {
	workID := scope.Forward.WorkItemID
	drained, revision, proof := scope.DrainedWriterObservation()
	key := scope.recoveryObservationKey()
	if scope.RecoveryDrainReceipt != nil {
		key = postgresReplicationWriterRecoveryDrainedKey(workID)
	}
	return scope.Cutover.Pending != nil && scope.Cutover.Pending.Step == change.FenceOriginal &&
		scope.IsolationRevision > scope.Grant.Revision && scope.Grant.Revision > scope.FenceRevision &&
		scope.IsolationEvidence.Validate() == nil && drained.Drained() &&
		revision > scope.recoveryObservationBasis().latestRevision() && proof.Validate() == nil &&
		slices.Contains(scope.Conditions, keyvalue.Condition{Key: key, ModRevision: revision}) &&
		slices.Contains(scope.Conditions, keyvalue.Condition{Key: postgresReplicationCutoffKey(workID)}) &&
		slices.Contains(scope.Conditions, keyvalue.Condition{Key: ReceiptKey(workID, 2)})
}

// PrepareInterruptedPostgresReplicationCutoff acknowledges only FenceOriginal.
// Cutoff, receipt, state and checkpoint advance in one compare-and-swap.
func (repository *Repository) PrepareInterruptedPostgresReplicationCutoff(
	ctx context.Context,
	ref AttemptRef,
	revision int64,
	actor workexecution.Identity,
	report change.PostgresReplicationWriterFenceRecoveryCutoff,
	at time.Time,
	resolve PostgresReplicationWriterFenceRecoveryAuthority,
) (PreparedInterruptedPostgresReplicationCutoff, error) {
	var zero PreparedInterruptedPostgresReplicationCutoff
	if ref.validate() != nil || len(report.Proof) == 0 || len(report.Proof) > postgresReplicationCutoffMaxBytes ||
		report.PriorRevision <= 0 || !validBridgeRetirementActor(ref.Executor, actor, actor) {
		return zero, invalidInterruptedPostgresReplicationWriterFence()
	}
	key := postgresReplicationCutoffKey(ref.WorkID)
	rows, err := repository.readExact(ctx, revision, key)
	if err != nil {
		return zero, err
	}
	defer keyvalue.ClearValues(rows)
	if rows[0] != nil {
		return repository.replayInterruptedPostgresReplicationCutoff(ctx, ref, revision, actor, rows[0], report, at)
	}
	scope, err := repository.ReadInterruptedPostgresReplicationWriterFence(ctx, ref, revision, actor, at, resolve)
	if err != nil {
		return zero, err
	}
	drained, drainedRevision, drainedEvidence := scope.DrainedWriterObservation()
	if !scope.readyForRecoveredCutoff() ||
		!freshPostgresReplicationStandbyObservation(report.ObservedAt, drained.ObservedAt, at) ||
		scope.RecoveryDrainGrant != nil && report.ObservedAt.Before(scope.RecoveryDrainGrant.ExpiresAt) ||
		at.Before(scope.RecoveryObservationRecordedAt) || at.Before(scope.RecoveryDrainReceiptRecordedAt) ||
		report.Validate(
			scope.Plan,
			scope.Intent.Effect,
			scope.IsolationEvidence,
			drained,
			drainedRevision,
			drainedEvidence,
		) != nil {
		return zero, invalidInterruptedPostgresReplicationWriterFence()
	}
	loaded, err := repository.load(ctx, ref, revision)
	if err != nil {
		return zero, err
	}
	receipt := change.Receipt{Effect: scope.Intent.Effect, Observed: scope.Intent.Effect.Target,
		Proof: scope.IsolationEvidence, FinalCommit: report.Reference}
	body := storedPostgresReplicationCutoff{
		Attempt: ref, FenceRevision: scope.FenceRevision, RecordedAt: at,
		Report: PostgresReplicationCutoffReport{
			DrainRevision: report.PriorRevision,
			DrainEvidence: report.PriorEvidence,
			Reference:     report.Reference,
			Cutoff:        bytes.Clone(report.Proof),
			ObservedAt:    report.ObservedAt,
		},
		Recovery: &storedPostgresReplicationRecoveredCutoff{Actor: actor, ExecutorRevision: scope.executorRevision,
			Basis: scope.recoveryObservationBasis(), ScopeSHA256: report.ScopeSHA256},
	}
	return repository.prepareRecoveredCutoffTransition(ctx, loaded, scope, body, receipt)
}

func (repository *Repository) prepareRecoveredCutoffTransition(ctx context.Context, loaded snapshot,
	scope InterruptedPostgresReplicationWriterFence, saved storedPostgresReplicationCutoff, receipt change.Receipt,
) (PreparedInterruptedPostgresReplicationCutoff, error) {
	var zero PreparedInterruptedPostgresReplicationCutoff
	locks, _, err := repository.readLocks(ctx, loaded)
	if err != nil {
		return zero, err
	}
	next, err := loaded.state.Cutover.Acknowledge(loaded.state.Plan, receipt)
	if err != nil {
		return zero, err
	}
	ref, receiptKey := saved.Attempt, ReceiptKey(saved.Attempt.WorkID, 2)
	native, err := encode(
		receiptKind,
		storedReceipt{Attempt: ref, Report: Report{GrantRevision: saved.FenceRevision, Receipt: receipt}},
	)
	if err != nil {
		return zero, err
	}
	defer clear(native)
	cutoff, err := encode(postgresReplicationCutoffKind, saved)
	if err != nil {
		return zero, err
	}
	defer clear(cutoff)
	loaded.state.Cutover = next
	transition, err := loaded.prepareTransition(
		receipt.Effect,
		receiptKey,
		native,
		4,
		saved.RecordedAt,
		loaded.guards(ref),
	)
	if err != nil {
		return zero, err
	}
	guards, err := joinPostgresCredentialReadConditionsWithin(
		keyvalue.MaximumDirectPostgresRestoreOperationsPerArm, scope.Conditions, transition.Conditions, locks)
	if err != nil {
		keyvalue.ClearMutationValues(transition.Mutations)
		return zero, err
	}
	transition.Conditions = guards
	transition.Mutations = append(
		transition.Mutations,
		keyvalue.Mutation{
			Type:  keyvalue.MutationPut,
			Key:   postgresReplicationCutoffKey(ref.WorkID),
			Value: bytes.Clone(cutoff),
		},
	)
	result := PreparedInterruptedPostgresReplicationCutoff{Change: transition, Receipt: receipt,
		Report: saved.recoveredReport(), Evidence: evidence(cutoff, receipt.Effect.Plan)}
	result.sealCutoff(ref)
	return result, nil
}

func (saved storedPostgresReplicationCutoff) recoveredReport() change.PostgresReplicationWriterFenceRecoveryCutoff {
	return change.PostgresReplicationWriterFenceRecoveryCutoff{Proof: bytes.Clone(saved.Report.Cutoff),
		Reference: saved.Report.Reference, ObservedAt: saved.Report.ObservedAt,
		PriorRevision: saved.Report.DrainRevision, PriorEvidence: saved.Report.DrainEvidence,
		ScopeSHA256: saved.Recovery.ScopeSHA256}
}
