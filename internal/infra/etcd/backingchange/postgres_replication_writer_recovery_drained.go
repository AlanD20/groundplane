package backingchange

import (
	"context"
	"slices"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

// DrainedWriterObservation returns the current positive custody proof. An
// admitted recovery round must finish before the cutoff can use its census.
func (scope InterruptedPostgresReplicationWriterFence) DrainedWriterObservation() (
	change.PostgresReplicationWriterFenceRecoveryObservation, int64, workexecution.Input,
) {
	if scope.RecoveryDrainReceipt != nil {
		return scope.RecoveryDrainReceipt.Observed, scope.RecoveryDrainReceiptRevision, scope.RecoveryDrainReceiptEvidence
	}
	if scope.RecoveryDrainGrant == nil && scope.RecoveryObservation.Drained() {
		return scope.RecoveryObservation, scope.RecoveryObservationRevision, scope.RecoveryObservationEvidence
	}
	return change.PostgresReplicationWriterFenceRecoveryObservation{}, 0, workexecution.Input{}
}

// PrepareInterruptedPostgresReplicationWriterRecoveryDrained records the
// empty writer census without advancing the native FenceOriginal checkpoint.
func (repository *Repository) PrepareInterruptedPostgresReplicationWriterRecoveryDrained(
	ctx context.Context,
	ref AttemptRef,
	revision int64,
	actor workexecution.Identity,
	receipt change.PostgresReplicationWriterRecoveryDrainReceipt,
	at time.Time,
	resolve PostgresReplicationWriterFenceRecoveryAuthority,
) (PreparedInterruptedPostgresReplicationWriterRecoveryDrain, error) {
	var zero PreparedInterruptedPostgresReplicationWriterRecoveryDrain
	scope, err := repository.ReadInterruptedPostgresReplicationWriterFence(ctx, ref, revision, actor, at, resolve)
	if err != nil {
		return zero, err
	}
	active := scope.RecoveryDrainGrant
	if active == nil || receipt.Actor != actor {
		return zero, invalidInterruptedPostgresReplicationWriterFence()
	}
	result := PreparedInterruptedPostgresReplicationWriterRecoveryDrain{
		Change: workqueue.Change{Conditions: scope.Conditions},
		Grant:  *active,
	}
	if scope.RecoveryDrainReceipt != nil {
		if !receipt.Equal(*scope.RecoveryDrainReceipt) {
			return zero, invalidInterruptedPostgresReplicationWriterFence()
		}
		result.Receipt, result.Evidence, result.ReplayRevision =
			scope.RecoveryDrainReceipt, scope.RecoveryDrainReceiptEvidence, scope.RecoveryDrainReceiptRevision
		result.sealWriterRecoveryDrain(ref, active.Revision, active.ObservationRevision)
		return result, nil
	}
	if !scope.validWriterRecoveryDrained(receipt, actor, at) {
		return zero, invalidInterruptedPostgresReplicationWriterFence()
	}
	receipt.Observed.Backends = slices.Clone(receipt.Observed.Backends)
	body := storedPostgresReplicationWriterRecoveryDrained{Forward: ref, ExecutorRevision: scope.executorRevision,
		GrantEvidence: scope.RecoveryDrainGrantEvidence, Receipt: receipt, RecordedAt: at}
	raw, err := encode(postgresReplicationWriterRecoveryDrainedKind, body)
	if err != nil {
		return zero, err
	}
	result.Receipt, result.Evidence = &receipt, evidence(raw, scope.Cutover.Plan)
	result.Change.Mutations = []keyvalue.Mutation{{
		Type: keyvalue.MutationPut, Key: postgresReplicationWriterRecoveryDrainedKey(ref.WorkID), Value: raw,
	}}
	result.sealWriterRecoveryDrain(ref, active.Revision, active.ObservationRevision)
	return result, nil
}

func (scope *InterruptedPostgresReplicationWriterFence) openWriterRecoveryDrained(ref AttemptRef,
	revision int64, row *keyvalue.KeyValue, at time.Time,
) error {
	key := postgresReplicationWriterRecoveryDrainedKey(ref.WorkID)
	saved, err := decode[storedPostgresReplicationWriterRecoveryDrained](
		postgresReplicationWriterRecoveryDrainedKind,
		row,
		key,
		revision,
	)
	active := scope.RecoveryDrainGrant
	if err != nil || row.Version != 1 || saved.Forward != ref || active == nil ||
		row.ModRevision <= active.Revision || saved.ExecutorRevision >= row.ModRevision ||
		!scope.recoveryObservationBasis().admitsExecutorRevision(saved.Receipt.Actor, saved.ExecutorRevision) ||
		saved.ExecutorRevision > scope.executorRevision ||
		saved.GrantEvidence != scope.RecoveryDrainGrantEvidence ||
		saved.RecordedAt.After(
			at,
		) || !validBridgeRetirementActor(ref.Executor, scope.Replacement, saved.Receipt.Actor) ||
		!scope.validWriterRecoveryDrained(saved.Receipt, saved.Receipt.Actor, saved.RecordedAt) {
		return invalidInterruptedPostgresReplicationWriterFence()
	}
	scope.RecoveryDrainReceipt, scope.RecoveryDrainReceiptRevision, scope.RecoveryDrainReceiptRecordedAt = &saved.Receipt, row.ModRevision, saved.RecordedAt
	scope.RecoveryDrainReceiptEvidence = evidence(row.Value, scope.Cutover.Plan)
	return nil
}

func (scope InterruptedPostgresReplicationWriterFence) validWriterRecoveryDrained(
	receipt change.PostgresReplicationWriterRecoveryDrainReceipt,
	actor workexecution.Identity,
	at time.Time,
) bool {
	active := scope.RecoveryDrainGrant
	return active != nil && receipt.Validate(*active, actor) == nil &&
		validBridgeRetirementActor(scope.Forward.Executor, actor, active.Actor) &&
		(actor == active.Actor || !receipt.Observed.ObservedAt.Before(active.ExpiresAt)) &&
		matchesInterruptedPostgresReplicationWriterFenceRecoveryObservation(scope, receipt.Observed, at)
}

func sameWriterRecoveryDrainGrant(left, right change.PostgresReplicationWriterRecoveryDrainGrant) bool {
	return left.PriorRevision == right.PriorRevision && left.ObservationRevision == right.ObservationRevision &&
		left.ObservationEvidence == right.ObservationEvidence && left.Actor == right.Actor &&
		left.Preflight.Equal(right.Preflight) && left.Revision == right.Revision && left.Replay == right.Replay &&
		left.AdmittedAt.Equal(right.AdmittedAt) && left.ExpiresAt.Equal(right.ExpiresAt)
}
