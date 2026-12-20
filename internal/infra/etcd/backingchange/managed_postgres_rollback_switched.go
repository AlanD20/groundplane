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

const managedPostgresRollbackSwitchedKind = "backing-change-managed-postgres-rollback-switch-observed"

type storedManagedPostgresRollbackSwitched struct {
	Attempt     AttemptRef                                             `json:"attempt"`
	Observation executionplan.ManagedPostgresRollbackSwitchObservation `json:"observation"`
	RecordedAt  time.Time                                              `json:"recorded_at"`
}

type PreparedManagedPostgresRollbackSwitched struct {
	PreparedReceipt
	Proof workexecution.Input
}

func managedPostgresRollbackSwitchedKey(workID string) string {
	return managedPostgresRollbackStateKey(workID) + "/switch-to-original-observed"
}

// PrepareManagedPostgresRollbackSwitched joins the Envoy readback to its
// consumed activation and current host ownership. The serving check and
// final publication advance separately.
func (repository *Repository) PrepareManagedPostgresRollbackSwitched(
	ctx context.Context,
	ref AttemptRef,
	revision int64,
	observation executionplan.ManagedPostgresRollbackSwitchObservation,
	at time.Time,
) (PreparedManagedPostgresRollbackSwitched, error) {
	var zero PreparedManagedPostgresRollbackSwitched
	bound, err := repository.readManagedPostgresRollbackAssignment(ctx, ref, revision)
	if err != nil {
		return zero, err
	}
	defer clearManagedPostgresRollbackSource(&bound.source)
	started, authorization, err := repository.readManagedPostgresRollbackSwitchPhase(ctx, ref, revision, bound)
	if err != nil {
		return zero, err
	}
	if authorization.dispatchRevision <= 0 ||
		observation.Recovery != (executionplan.ManagedPostgresRollbackServingRecovery{}) ||
		!recordcodec.IsCanonicalUTC(at) ||
		at.Before(observation.ObservedAt) {
		return zero, conflict("Managed PostgreSQL rollback switch readback requires its exact committed activation")
	}
	key := managedPostgresRollbackSwitchedKey(ref.WorkID)
	rows, err := repository.readExact(ctx, revision, key)
	if err != nil {
		return zero, err
	}
	defer keyvalue.ClearValues(rows)
	view := bound.view
	if view.Checkpoint.Record != nil && view.Checkpoint.Record.Sequence >= 4 {
		stored, proof, err := openManagedPostgresRollbackSwitched(
			rows[0],
			key,
			revision,
			ref,
			bound,
			started,
			authorization,
		)
		if err != nil || stored.Observation != observation || at.Before(stored.RecordedAt) {
			return zero, conflict("Managed PostgreSQL rollback switch replay differs from its first receipt")
		}
		return PreparedManagedPostgresRollbackSwitched{
			PreparedReceipt: PreparedReceipt{Change: workqueue.Change{Conditions: authorization.conditions},
				ReplayRevision: rows[0].ModRevision},
			Proof: proof,
		}, nil
	}
	if rows[0] != nil || !liveManagedPostgresRollbackCheckpoint(view, 3, at) {
		return zero, conflict(
			"Managed PostgreSQL rollback switch readback requires its active original Start checkpoint",
		)
	}
	if err := validateManagedPostgresRollbackSwitched(view, started, authorization, observation, at); err != nil {
		return zero, err
	}
	return prepareManagedPostgresRollbackSwitched(ref, bound, observation, at, authorization.conditions)
}

func prepareManagedPostgresRollbackSwitched(ref AttemptRef, bound managedPostgresRollbackAssignment,
	observation executionplan.ManagedPostgresRollbackSwitchObservation, at time.Time, guards []keyvalue.Condition,
) (PreparedManagedPostgresRollbackSwitched, error) {
	var zero PreparedManagedPostgresRollbackSwitched
	stored := storedManagedPostgresRollbackSwitched{Attempt: ref, Observation: observation, RecordedAt: at}
	prepared, proof, err := prepareManagedPostgresRollbackCheckpoint(ref, bound, change.SwitchToOriginal, 4, at, guards,
		managedPostgresRollbackSwitchedKey(ref.WorkID), managedPostgresRollbackSwitchedKind, stored)
	if err != nil {
		return zero, err
	}
	return PreparedManagedPostgresRollbackSwitched{
		PreparedReceipt: PreparedReceipt{Change: prepared},
		Proof:           proof,
	}, nil
}

func prepareManagedPostgresRollbackCheckpoint(
	ref AttemptRef,
	bound managedPostgresRollbackAssignment,
	step change.RollbackStep,
	sequence uint64,
	at time.Time,
	guards []keyvalue.Condition,
	key, kind string,
	record any,
) (workqueue.Change, workexecution.Input, error) {
	var zero workqueue.Change
	var noProof workexecution.Input
	raw, err := encode(kind, record)
	if err != nil {
		return zero, noProof, err
	}
	defer clear(raw)
	proof := evidence(raw, bound.progress.Plan)
	view := bound.view
	checkpoint, err := workqueue.PrepareCheckpoint(
		view.Work.Item,
		view.Attempt,
		view.Checkpoint,
		workexecution.Checkpoint{
			AttemptID: ref.AttemptID, Sequence: sequence, RecordedAt: at, Evidence: proof,
			StageID: postgresRollbackStageID(view.Work.Task.Task, step),
		},
	)
	if err != nil {
		return zero, noProof, err
	}
	defer keyvalue.ClearMutationValues(checkpoint.Mutations)
	prepared, err := workqueue.JoinChanges(
		checkpoint,
		workqueue.Change{Conditions: guards, Mutations: []keyvalue.Mutation{
			{Type: keyvalue.MutationPut, Key: key, Value: raw},
		}},
	)
	if err != nil {
		return zero, noProof, err
	}
	if err := validatePostgresRollbackCheckpointBounds(prepared.Conditions, prepared.Mutations); err != nil {
		return zero, noProof, err
	}
	prepared.Mutations = keyvalue.CloneMutations(prepared.Mutations)
	return prepared, proof, nil
}

func validateManagedPostgresRollbackSwitched(
	view workqueue.ResumeView,
	started managedPostgresRollbackStartedDelivery,
	authorization managedPostgresRollbackSwitchAuthorization,
	observation executionplan.ManagedPostgresRollbackSwitchObservation,
	recordedAt time.Time,
) error {
	if !executionplan.ValidManagedPostgresRollbackSwitchRecordTime(view.Attempt.Attempt, observation, recordedAt) ||
		observation.ObservedAt.Before(
			authorization.dispatch.RecordedAt,
		) || recordedAt.Sub(observation.ObservedAt) > 30*time.Second {
		return conflict("Managed PostgreSQL rollback switch requires fresh readback after activation")
	}
	if observation.Recovery != (executionplan.ManagedPostgresRollbackServingRecovery{}) {
		return executionplan.ValidateManagedPostgresRollbackSwitchRecoveryObservation(
			view.Attempt.Attempt,
			started.delivery,
			managedPostgresRollbackSwitchReadbackAdmission(authorization),
			observation,
		)
	}
	if !recordedAt.Before(view.Work.Task.Task.Deadline) {
		return conflict("Managed PostgreSQL rollback switch readback is outside its original Task window")
	}
	return executionplan.ValidateManagedPostgresRollbackSwitchObservation(view.Attempt.Attempt, started.delivery,
		managedPostgresRollbackSwitchReadbackAdmission(authorization), observation)
}

func openManagedPostgresRollbackSwitched(
	row *keyvalue.KeyValue,
	key string,
	revision int64,
	ref AttemptRef,
	bound managedPostgresRollbackAssignment,
	started managedPostgresRollbackStartedDelivery,
	authorization managedPostgresRollbackSwitchAuthorization,
) (storedManagedPostgresRollbackSwitched, workexecution.Input, error) {
	var zero storedManagedPostgresRollbackSwitched
	var noProof workexecution.Input
	stored, err := decode[storedManagedPostgresRollbackSwitched](
		managedPostgresRollbackSwitchedKind,
		row,
		key,
		revision,
	)
	checkpoint := bound.view.Checkpoint
	if err != nil || row.Version != 1 || checkpoint.Record == nil || checkpoint.Record.Sequence < 4 ||
		row.ModRevision > checkpoint.Revision ||
		authorization.dispatchRevision <= 0 ||
		row.ModRevision <= authorization.dispatchRevision ||
		stored.Attempt != ref ||
		stored.RecordedAt.After(checkpoint.Record.RecordedAt) {
		return zero, noProof, conflict("Managed PostgreSQL rollback switch receipt differs from its checkpoint")
	}
	proof := evidence(row.Value, bound.progress.Plan)
	if checkpoint.Record.Sequence == 4 &&
		(row.ModRevision != checkpoint.Revision || proof != checkpoint.Record.Evidence ||
			!stored.RecordedAt.Equal(checkpoint.Record.RecordedAt)) ||
		checkpoint.Record.Sequence > 4 && row.ModRevision >= checkpoint.Revision {
		return zero, noProof, conflict("Managed PostgreSQL rollback switch checkpoint has different evidence")
	}
	if err := validateManagedPostgresRollbackSwitched(bound.view, started, authorization, stored.Observation, stored.RecordedAt); err != nil {
		return zero, noProof, err
	}
	return stored, proof, nil
}

type managedPostgresRollbackSwitchedDelivery struct {
	delivery   executionplan.ManagedPostgresRollbackAssignment
	recordedAt time.Time
	conditions []keyvalue.Condition
}

func (repository *Repository) readManagedPostgresRollbackSwitchedDelivery(
	ctx context.Context,
	ref AttemptRef,
	revision int64,
	bound managedPostgresRollbackAssignment,
	started managedPostgresRollbackStartedDelivery,
) (managedPostgresRollbackSwitchedDelivery, error) {
	var zero managedPostgresRollbackSwitchedDelivery
	key := managedPostgresRollbackSwitchedKey(ref.WorkID)
	rows, err := repository.readExact(ctx, revision, key)
	if err != nil {
		return zero, err
	}
	defer keyvalue.ClearValues(rows)
	delivery, checkpoint := started.delivery, bound.view.Checkpoint
	if checkpoint.Record == nil || checkpoint.Record.Sequence < 4 {
		if rows[0] != nil {
			return zero, conflict("Managed PostgreSQL rollback has switch evidence without its checkpoint")
		}
		return managedPostgresRollbackSwitchedDelivery{delivery: delivery}, nil
	}
	authorization, err := repository.readManagedPostgresRollbackSwitchAuthorization(ctx, ref, revision, bound, started)
	if err != nil {
		return zero, err
	}
	switched, proof, err := openManagedPostgresRollbackSwitched(
		rows[0],
		key,
		revision,
		ref,
		bound,
		started,
		authorization,
	)
	if err != nil {
		return zero, err
	}
	delivery.Switched, delivery.SwitchProof = &switched.Observation, proof
	delivery.SwitchRevision, delivery.CheckpointRevision = rows[0].ModRevision, rows[0].ModRevision
	if recovery := switched.Observation.Recovery; recovery != (executionplan.ManagedPostgresRollbackServingRecovery{}) {
		leaseGuard, err := repository.verifyManagedPostgresRollbackSwitchRecovery(
			ctx,
			ref,
			revision,
			authorization,
			recovery,
		)
		if err != nil || leaseGuard.ModRevision >= rows[0].ModRevision {
			return zero, conflict("Managed PostgreSQL rollback switch readback differs from its replacement lease")
		}
		authorization.conditions = append(authorization.conditions, leaseGuard)
	}
	return managedPostgresRollbackSwitchedDelivery{
		delivery:   delivery,
		recordedAt: switched.RecordedAt,
		conditions: authorization.conditions,
	}, nil
}
