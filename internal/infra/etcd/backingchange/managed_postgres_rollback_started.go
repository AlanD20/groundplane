package backingchange

import (
	"context"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/recordcodec"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

const managedPostgresRollbackStartedKind = "backing-change-managed-postgres-rollback-original-started"

type storedManagedPostgresRollbackStarted struct {
	Attempt     AttemptRef                                              `json:"attempt"`
	Observation executionplan.ManagedPostgresRollbackStartedObservation `json:"observation"`
	RecordedAt  time.Time                                               `json:"recorded_at"`
}

type PreparedManagedPostgresRollbackStarted struct {
	PreparedReceipt
	Proof workexecution.Input
}

func managedPostgresRollbackStartedKey(workID string) string {
	return managedPostgresRollbackStateKey(workID) + "/original-started"
}

// PrepareManagedPostgresRollbackStarted records the one authorized original
// Start and its new private endpoint. It grants no change to Envoy or restart
// policy. A lost response must match the immutable receipt on replay.
func (repository *Repository) PrepareManagedPostgresRollbackStarted(ctx context.Context, ref AttemptRef, revision int64,
	observation executionplan.ManagedPostgresRollbackStartedObservation, at time.Time,
) (PreparedManagedPostgresRollbackStarted, error) {
	var zero PreparedManagedPostgresRollbackStarted
	bound, err := repository.readManagedPostgresRollbackAssignment(ctx, ref, revision)
	if err != nil {
		return zero, err
	}
	defer clearManagedPostgresRollbackSource(&bound.source)
	verified, err := repository.readManagedPostgresRollbackVerifiedDelivery(ctx, ref, revision, bound)
	if err != nil {
		return zero, err
	}
	grant, err := repository.readManagedPostgresRollbackEnable(ctx, ref, revision, bound, verified)
	if err != nil {
		return zero, err
	}
	if grant.revision <= 0 || observation.Recovery != (executionplan.ManagedPostgresRollbackServingRecovery{}) ||
		!recordcodec.IsCanonicalUTC(at) || at.Before(observation.ObservedAt) {
		return zero, conflict(
			"Managed PostgreSQL rollback original Start readback requires its exact committed admission",
		)
	}
	key := managedPostgresRollbackStartedKey(ref.WorkID)
	rows, err := repository.readExact(ctx, revision, key)
	if err != nil {
		return zero, err
	}
	defer keyvalue.ClearValues(rows)
	guards := append(grant.conditions, keyvalue.Condition{Key: key, ModRevision: rollbackOptionalRevision(rows[0])})
	view := bound.view
	if view.Checkpoint.Record != nil && view.Checkpoint.Record.Sequence >= 3 {
		record, proof, err := openManagedPostgresRollbackStarted(rows[0], key, revision, ref, bound, verified, grant)
		if err != nil || record.Observation != observation || at.Before(record.RecordedAt) {
			return zero, conflict(
				"Managed PostgreSQL rollback original Start replay differs from the committed receipt",
			)
		}
		return PreparedManagedPostgresRollbackStarted{
			PreparedReceipt: PreparedReceipt{Change: workqueue.Change{Conditions: guards},
				ReplayRevision: rows[0].ModRevision},
			Proof: proof,
		}, nil
	}
	if rows[0] != nil || !liveManagedPostgresRollbackCheckpoint(view, 2, at) {
		return zero, conflict(
			"Managed PostgreSQL rollback original Start readback is outside its verification checkpoint",
		)
	}
	if err := validateManagedPostgresRollbackStarted(view.Attempt.Attempt, verified, grant, observation, at); err != nil {
		return zero, err
	}
	return prepareManagedPostgresRollbackStarted(ref, bound, observation, at, guards)
}

func prepareManagedPostgresRollbackStarted(ref AttemptRef, bound managedPostgresRollbackAssignment,
	observation executionplan.ManagedPostgresRollbackStartedObservation, at time.Time, guards []keyvalue.Condition,
) (PreparedManagedPostgresRollbackStarted, error) {
	var zero PreparedManagedPostgresRollbackStarted
	stored := storedManagedPostgresRollbackStarted{Attempt: ref, Observation: observation, RecordedAt: at}
	raw, err := encode(managedPostgresRollbackStartedKind, stored)
	if err != nil {
		return zero, err
	}
	defer clear(raw)
	proof := evidence(raw, bound.progress.Plan)
	view := bound.view
	checkpoint, err := workqueue.PrepareCheckpoint(
		view.Work.Item,
		view.Attempt,
		view.Checkpoint,
		workexecution.Checkpoint{
			AttemptID: ref.AttemptID, Sequence: 3, RecordedAt: at, Evidence: proof,
			StageID: postgresRollbackStageID(view.Work.Task.Task, change.EnableOriginal),
		},
	)
	if err != nil {
		return zero, err
	}
	defer keyvalue.ClearMutationValues(checkpoint.Mutations)
	prepared, err := workqueue.JoinChanges(
		checkpoint,
		workqueue.Change{Conditions: guards, Mutations: []keyvalue.Mutation{
			{Type: keyvalue.MutationPut, Key: managedPostgresRollbackStartedKey(ref.WorkID), Value: raw},
		}},
	)
	if err != nil {
		return zero, err
	}
	if err := validatePostgresRollbackCheckpointBounds(prepared.Conditions, prepared.Mutations); err != nil {
		return zero, err
	}
	prepared.Mutations = keyvalue.CloneMutations(prepared.Mutations)
	return PreparedManagedPostgresRollbackStarted{PreparedReceipt: PreparedReceipt{Change: prepared}, Proof: proof}, nil
}

func validateManagedPostgresRollbackStarted(
	attempt workexecution.Attempt,
	verified managedPostgresRollbackVerifiedDelivery,
	grant managedPostgresRollbackEnable,
	observation executionplan.ManagedPostgresRollbackStartedObservation,
	recordedAt time.Time,
) error {
	if !executionplan.ValidManagedPostgresRollbackStartedRecordTime(attempt, observation, recordedAt) ||
		recordedAt.Sub(observation.ObservedAt) > 30*time.Second {
		return conflict("Managed PostgreSQL rollback requires a fresh original Start observation")
	}
	if observation.Recovery != (executionplan.ManagedPostgresRollbackServingRecovery{}) {
		return executionplan.ValidateManagedPostgresRollbackStartedRecoveryObservation(attempt, verified.delivery,
			managedPostgresRollbackStartedReadbackAdmission(grant), observation)
	}
	return executionplan.ValidateManagedPostgresRollbackStartedObservation(
		attempt,
		verified.delivery,
		executionplan.ManagedPostgresRollbackEnableAdmission{
			Effect:     grant.record.Effect,
			Revision:   grant.revision,
			AdmittedAt: grant.record.RecordedAt,
		},
		observation,
	)
}

func openManagedPostgresRollbackStarted(
	row *keyvalue.KeyValue,
	key string,
	revision int64,
	ref AttemptRef,
	bound managedPostgresRollbackAssignment,
	verified managedPostgresRollbackVerifiedDelivery,
	grant managedPostgresRollbackEnable,
) (storedManagedPostgresRollbackStarted, workexecution.Input, error) {
	var zero storedManagedPostgresRollbackStarted
	var noProof workexecution.Input
	stored, err := decode[storedManagedPostgresRollbackStarted](managedPostgresRollbackStartedKind, row, key, revision)
	checkpoint := bound.view.Checkpoint
	if err != nil || grant.revision <= 0 || checkpoint.Record == nil || checkpoint.Record.Sequence < 3 ||
		row.Version != 1 ||
		row.ModRevision > checkpoint.Revision ||
		row.ModRevision <= grant.revision ||
		stored.Attempt != ref ||
		stored.RecordedAt.After(checkpoint.Record.RecordedAt) {
		return zero, noProof, conflict(
			"Managed PostgreSQL rollback original Start differs from its committed checkpoint",
		)
	}
	proof := evidence(row.Value, bound.progress.Plan)
	if checkpoint.Record.Sequence == 3 &&
		(row.ModRevision != checkpoint.Revision || proof != checkpoint.Record.Evidence ||
			!stored.RecordedAt.Equal(checkpoint.Record.RecordedAt)) ||
		checkpoint.Record.Sequence > 3 && row.ModRevision >= checkpoint.Revision {
		return zero, noProof, conflict("Managed PostgreSQL rollback original Start checkpoint has different evidence")
	}
	if err := validateManagedPostgresRollbackStarted(bound.view.Attempt.Attempt, verified, grant, stored.Observation, stored.RecordedAt); err != nil {
		return zero, noProof, err
	}
	return stored, proof, nil
}

type managedPostgresRollbackStartedDelivery struct {
	delivery   executionplan.ManagedPostgresRollbackAssignment
	recordedAt time.Time
	conditions []keyvalue.Condition
}

func (repository *Repository) readManagedPostgresRollbackStartedDelivery(
	ctx context.Context,
	ref AttemptRef,
	revision int64,
	bound managedPostgresRollbackAssignment,
	verified managedPostgresRollbackVerifiedDelivery,
) (managedPostgresRollbackStartedDelivery, error) {
	var zero managedPostgresRollbackStartedDelivery
	key := managedPostgresRollbackStartedKey(ref.WorkID)
	rows, err := repository.readExact(ctx, revision, key)
	if err != nil {
		return zero, err
	}
	defer keyvalue.ClearValues(rows)
	delivery, checkpoint := verified.delivery, bound.view.Checkpoint
	if checkpoint.Record == nil || checkpoint.Record.Sequence < 3 {
		if rows[0] != nil {
			return zero, conflict("Managed PostgreSQL rollback has original Start evidence without its checkpoint")
		}
		return managedPostgresRollbackStartedDelivery{delivery: delivery}, nil
	}
	grant, err := repository.readManagedPostgresRollbackEnable(ctx, ref, revision, bound, verified)
	if err != nil {
		return zero, err
	}
	started, proof, err := openManagedPostgresRollbackStarted(rows[0], key, revision, ref, bound, verified, grant)
	if err != nil {
		return zero, err
	}
	delivery.Started, delivery.StartedProof = &started.Observation, proof
	delivery.StartedRevision, delivery.CheckpointRevision = rows[0].ModRevision, rows[0].ModRevision
	if recovery := started.Observation.Recovery; recovery != (executionplan.ManagedPostgresRollbackServingRecovery{}) {
		guard, err := repository.verifyManagedPostgresRollbackStartedRecovery(ctx, ref, revision, grant, recovery)
		if err != nil || guard.ModRevision >= rows[0].ModRevision {
			return zero, conflict("Managed PostgreSQL rollback Start readback differs from its replacement lease")
		}
		grant.conditions = append(grant.conditions, guard)
	}
	return managedPostgresRollbackStartedDelivery{delivery: delivery, recordedAt: started.RecordedAt,
		conditions: append(grant.conditions, keyvalue.Condition{Key: key, ModRevision: rows[0].ModRevision})}, nil
}
