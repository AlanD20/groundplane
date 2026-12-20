package backingchange

import (
	"bytes"
	"context"
	"time"

	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/recordcodec"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

const managedPostgresRollbackPreflightKind = "backing-change-managed-postgres-rollback-preflight"

type managedPostgresRollbackPreflight struct {
	Attempt       AttemptRef                                                `json:"attempt"`
	Approval      workexecution.Input                                       `json:"approval"`
	StateRevision int64                                                     `json:"state_revision"`
	Observation   executionplan.ManagedPostgresRollbackPreflightObservation `json:"observation"`
	Proof         workexecution.Input                                       `json:"proof"`
	RecordedAt    time.Time                                                 `json:"recorded_at"`
}

func managedPostgresRollbackPreflightKey(workID string) string {
	return managedPostgresRollbackStateKey(workID) + "/preflight"
}

func (bound managedPostgresRollbackAssignment) delivery() executionplan.ManagedPostgresRollbackAssignment {
	source := bound.source
	return executionplan.ManagedPostgresRollbackAssignment{
		Plan: source.Plan, ForwardPlan: source.Forward, ForwardCutover: source.Cutover, Authority: source.Authority,
		Endpoint: source.Endpoint, Current: source.Current, Original: source.Original, Progress: bound.progress,
		OriginalReplicationCleanup: source.replicationCleanup,
		ReadRevision:               bound.view.Work.ReadRevision, StateRevision: bound.stateRevision,
		OriginalFence: executionplan.PostgresRollbackFencedRuntime{ContainerID: source.OriginalFence.ContainerID,
			StartedAt: source.OriginalFence.StartedAt, FinishedAt: source.OriginalFence.FinishedAt, Storage: source.OriginalFence.Storage},
	}
}

func (repository *Repository) ReadManagedPostgresRollbackAssignment(ctx context.Context, ref AttemptRef, revision int64,
) (executionplan.ManagedPostgresRollbackAssignment, error) {
	var zero executionplan.ManagedPostgresRollbackAssignment
	bound, err := repository.readManagedPostgresRollbackAssignment(ctx, ref, revision)
	if err != nil {
		return zero, err
	}
	defer clearManagedPostgresRollbackSource(&bound.source)
	verified, err := repository.readManagedPostgresRollbackVerifiedDelivery(ctx, ref, revision, bound)
	if err != nil {
		return zero, err
	}
	started, err := repository.readManagedPostgresRollbackStartedDelivery(ctx, ref, revision, bound, verified)
	if err != nil {
		return zero, err
	}
	switched, err := repository.readManagedPostgresRollbackSwitchedDelivery(ctx, ref, revision, bound, started)
	if err != nil {
		return zero, err
	}
	return repository.managedPostgresRollbackServingDelivery(ctx, ref, revision, bound, switched)
}

type managedPostgresRollbackVerifiedDelivery struct {
	delivery   executionplan.ManagedPostgresRollbackAssignment
	recordedAt time.Time
	conditions []keyvalue.Condition
}

func (repository *Repository) readManagedPostgresRollbackVerifiedDelivery(
	ctx context.Context,
	ref AttemptRef,
	revision int64,
	bound managedPostgresRollbackAssignment,
) (managedPostgresRollbackVerifiedDelivery, error) {
	var zero managedPostgresRollbackVerifiedDelivery
	fence, err := repository.readManagedPostgresRollbackFencedDelivery(ctx, ref, revision, bound)
	if err != nil {
		return zero, err
	}
	original, err := repository.readManagedPostgresRollbackOriginal(ctx, ref, revision, bound, fence)
	if err != nil {
		return zero, err
	}
	verified := managedPostgresRollbackVerifiedDelivery{delivery: fence.delivery, conditions: fence.conditions}
	if original.revision != 0 {
		verified.delivery.OriginalVerified = &original.record.Observation
		verified.delivery.OriginalVerificationRevision, verified.delivery.OriginalVerificationProof = original.revision, original.proof
		verified.delivery.CheckpointRevision = original.revision
		verified.recordedAt = original.record.RecordedAt
		verified.conditions = append(
			verified.conditions,
			keyvalue.Condition{Key: managedPostgresRollbackOriginalKey(ref.WorkID), ModRevision: original.revision},
		)
		if original.lease.Key != "" {
			verified.conditions = append(verified.conditions, original.lease)
		}
	}
	return verified, nil
}

type managedPostgresRollbackFencedDelivery struct {
	delivery   executionplan.ManagedPostgresRollbackAssignment
	recordedAt time.Time
	conditions []keyvalue.Condition
}

func (repository *Repository) readManagedPostgresRollbackFencedDelivery(
	ctx context.Context,
	ref AttemptRef,
	revision int64,
	bound managedPostgresRollbackAssignment,
) (managedPostgresRollbackFencedDelivery, error) {
	var zero managedPostgresRollbackFencedDelivery
	delivery, err := repository.managedPostgresRollbackPreflightDelivery(ctx, ref, revision, bound)
	if err != nil {
		return zero, err
	}
	key := managedPostgresRollbackFencedKey(ref.WorkID)
	rows, err := repository.readExact(ctx, revision, key)
	if err != nil {
		return zero, err
	}
	defer keyvalue.ClearValues(rows)
	checkpoint := bound.view.Checkpoint
	if checkpoint.Record == nil {
		if rows[0] != nil {
			return zero, conflict("Managed PostgreSQL rollback has a fence receipt without its native checkpoint")
		}
		return managedPostgresRollbackFencedDelivery{delivery: delivery}, nil
	}
	fenced, err := decode[storedManagedPostgresRollbackFenced](
		managedPostgresRollbackFencedKind,
		rows[0],
		key,
		revision,
	)
	if err != nil {
		return zero, err
	}
	// A recovered fence can have a late receipt while its grant and actions
	// are still required to belong to the original execution window.
	grantAt := fenced.RecordedAt
	if fenced.Observation.Recovery != (executionplan.ManagedPostgresRollbackServingRecovery{}) {
		grantAt = time.Time{}
	}
	closure, err := repository.readManagedPostgresRollbackFenceClosure(ctx, ref, revision, bound, grantAt)
	if err != nil {
		return zero, err
	}
	proof, err := verifyManagedPostgresRollbackFenced(rows[0], ref, bound, delivery, closure, fenced)
	if err != nil {
		return zero, err
	}
	delivery.CheckpointRevision, delivery.FenceRevision = rows[0].ModRevision, rows[0].ModRevision
	delivery.Fenced, delivery.FenceProof = &fenced.Observation, proof
	conditions := append(closure.grant.conditions, closure.actions.Conditions...)
	conditions = append(conditions, keyvalue.Condition{Key: key, ModRevision: delivery.FenceRevision})
	if recovery := fenced.Observation.Recovery; recovery != (executionplan.ManagedPostgresRollbackServingRecovery{}) {
		guard, err := repository.verifyManagedPostgresRollbackFencedRecovery(ctx, ref, revision, closure, recovery)
		if err != nil || guard.ModRevision >= rows[0].ModRevision {
			return zero, conflict("Managed PostgreSQL rollback fence differs from its replacement lease")
		}
		conditions = append(conditions, guard)
	}
	return managedPostgresRollbackFencedDelivery{
		delivery:   delivery,
		recordedAt: fenced.RecordedAt,
		conditions: conditions,
	}, nil
}

func (repository *Repository) managedPostgresRollbackPreflightDelivery(
	ctx context.Context,
	ref AttemptRef,
	revision int64,
	bound managedPostgresRollbackAssignment,
) (executionplan.ManagedPostgresRollbackAssignment, error) {
	var zero executionplan.ManagedPostgresRollbackAssignment
	delivery := bound.delivery()
	key := managedPostgresRollbackPreflightKey(ref.WorkID)
	rows, err := repository.readExact(ctx, revision, key)
	if err != nil {
		return zero, err
	}
	defer keyvalue.ClearValues(rows)
	if rows[0] == nil {
		if bound.view.Checkpoint.Record != nil {
			return zero, conflict("Managed PostgreSQL rollback fence checkpoint has no preflight receipt")
		}
		return delivery, nil
	}
	proof, err := openManagedPostgresRollbackPreflight(rows[0], key, revision, ref, bound, delivery)
	if err != nil {
		return zero, err
	}
	delivery.Preflight, delivery.PreflightRevision = &proof.Observation, rows[0].ModRevision
	return delivery, nil
}

// PrepareManagedPostgresRollbackPreflight retains exact readback at the
// active rollback attempt. It never grants a fence, a Start or a switch.
func (repository *Repository) PrepareManagedPostgresRollbackPreflight(
	ctx context.Context,
	ref AttemptRef,
	revision int64,
	observation executionplan.ManagedPostgresRollbackPreflightObservation,
	at time.Time,
) (PreparedReceipt, error) {
	var zero PreparedReceipt
	bound, err := repository.readManagedPostgresRollbackAssignment(ctx, ref, revision)
	if err != nil {
		return zero, err
	}
	defer clearManagedPostgresRollbackSource(&bound.source)
	attempt := bound.view.Attempt.Attempt
	at = at.UTC()
	if attempt.StartedAt == nil || !recordcodec.IsCanonicalUTC(at) {
		return zero, conflict("Managed PostgreSQL rollback preflight requires the current running attempt")
	}
	delivery := bound.delivery()
	proof, err := executionplan.ValidateManagedPostgresRollbackPreflight(attempt, delivery, observation)
	if err != nil {
		return zero, err
	}
	key := managedPostgresRollbackPreflightKey(ref.WorkID)
	rows, err := repository.readExact(ctx, revision, key)
	if err != nil {
		return zero, err
	}
	defer keyvalue.ClearValues(rows)
	record := managedPostgresRollbackPreflight{
		Attempt:       ref,
		Approval:      attempt.Input,
		StateRevision: bound.stateRevision,
		Observation:   observation,
		Proof:         proof,
		RecordedAt:    at,
	}
	guards := append(bound.conditions, keyvalue.Condition{Key: key, ModRevision: rollbackOptionalRevision(rows[0])})
	if row := rows[0]; row != nil {
		retained, err := openManagedPostgresRollbackPreflight(row, key, revision, ref, bound, delivery)
		if err != nil || at.Before(retained.RecordedAt) {
			return zero, conflict("Managed PostgreSQL rollback preflight cannot reopen its original receipt")
		}
		record.RecordedAt = retained.RecordedAt
		raw, err := encodeWithin(
			managedPostgresRollbackPreflightKind,
			record,
			executionplan.ManagedPostgresRollbackPreflightRecordBytes,
		)
		defer clear(raw)
		if err != nil || !bytes.Equal(raw, row.Value) {
			return zero, conflict("Managed PostgreSQL rollback preflight differs from its first receipt")
		}
		return PreparedReceipt{Change: workqueue.Change{Conditions: guards}, ReplayRevision: row.ModRevision}, nil
	}
	if bound.view.Checkpoint.Record != nil {
		return zero, conflict("Managed PostgreSQL rollback cannot admit preflight after the fence checkpoint")
	}
	if !at.Before(attempt.Deadline) || at.Before(observation.ObservedAt) ||
		at.Sub(observation.ObservedAt) > 30*time.Second {
		return zero, conflict(
			"Managed PostgreSQL rollback preflight requires a fresh observation inside the attempt window",
		)
	}
	raw, err := encodeWithin(
		managedPostgresRollbackPreflightKind,
		record,
		executionplan.ManagedPostgresRollbackPreflightRecordBytes,
	)
	if err != nil {
		return zero, err
	}
	return PreparedReceipt{Change: workqueue.Change{Conditions: guards,
		Mutations: []keyvalue.Mutation{{Type: keyvalue.MutationPut, Key: key, Value: raw}}}}, nil
}

func openManagedPostgresRollbackPreflight(row *keyvalue.KeyValue, key string, revision int64, ref AttemptRef,
	bound managedPostgresRollbackAssignment, delivery executionplan.ManagedPostgresRollbackAssignment,
) (managedPostgresRollbackPreflight, error) {
	var zero managedPostgresRollbackPreflight
	saved, err := decodeWithin[managedPostgresRollbackPreflight](
		managedPostgresRollbackPreflightKind,
		row,
		key,
		revision,
		executionplan.ManagedPostgresRollbackPreflightRecordBytes,
	)
	attempt := bound.view.Attempt.Attempt
	if err != nil || attempt.StartedAt == nil || row.Version != 1 || row.ModRevision <= bound.view.Attempt.Revision ||
		saved.Attempt != ref || saved.Approval != attempt.Input || saved.StateRevision != bound.stateRevision ||
		!recordcodec.IsCanonicalUTC(saved.RecordedAt) || !saved.RecordedAt.Before(attempt.Deadline) ||
		saved.RecordedAt.Before(
			saved.Observation.ObservedAt,
		) || saved.RecordedAt.Sub(saved.Observation.ObservedAt) > 30*time.Second {
		return zero, conflict("Managed PostgreSQL rollback preflight is missing its exact recorded authority")
	}
	proof, err := executionplan.ValidateManagedPostgresRollbackPreflight(attempt, delivery, saved.Observation)
	if err != nil || proof != saved.Proof {
		return zero, conflict("Managed PostgreSQL rollback preflight is missing its exact readback proof")
	}
	return saved, nil
}
