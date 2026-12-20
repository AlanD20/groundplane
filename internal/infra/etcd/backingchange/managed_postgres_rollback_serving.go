package backingchange

import (
	"context"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/environmentprojection"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/recordcodec"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

const managedPostgresRollbackServingKind = environmentprojection.BackingManagedPostgresRollbackServingKind

type storedManagedPostgresRollbackServing = environmentprojection.BackingManagedPostgresRollbackServingWitness

type PreparedManagedPostgresRollbackServing struct {
	PreparedReceipt
	Proof workexecution.Input
}

func managedPostgresRollbackServingKey(workID string) string {
	return managedPostgresRollbackStateKey(workID) + "/serving-verified"
}

// PrepareManagedPostgresRollbackServed records serving through the stable
// endpoint and readback of the exact reviewed restart policy. The serving
// receipt and the final native checkpoint commit together before publication.
func (repository *Repository) PrepareManagedPostgresRollbackServed(ctx context.Context, ref AttemptRef, revision int64,
	observation executionplan.ManagedPostgresRollbackServingObservation, at time.Time,
) (PreparedManagedPostgresRollbackServing, error) {
	var zero PreparedManagedPostgresRollbackServing
	if observation.Recovery != (executionplan.ManagedPostgresRollbackServingRecovery{}) {
		return zero, conflict(
			"Managed PostgreSQL rollback serving recovery requires its authenticated replacement route",
		)
	}
	bound, err := repository.readManagedPostgresRollbackAssignment(ctx, ref, revision)
	if err != nil {
		return zero, err
	}
	defer clearManagedPostgresRollbackSource(&bound.source)
	switched, authorization, err := repository.readManagedPostgresRollbackServingPhase(ctx, ref, revision, bound)
	if err != nil {
		return zero, err
	}
	if authorization.dispatchRevision <= 0 || !recordcodec.IsCanonicalUTC(at) ||
		at.Before(observation.Readback.ObservedAt) {
		return zero, conflict("Managed PostgreSQL rollback serving readback requires its exact policy admission")
	}
	key := managedPostgresRollbackServingKey(ref.WorkID)
	rows, err := repository.readExact(ctx, revision, key)
	if err != nil {
		return zero, err
	}
	defer keyvalue.ClearValues(rows)
	view := bound.view
	if view.Checkpoint.Record != nil && view.Checkpoint.Record.Sequence == 5 {
		stored, proof, err := openManagedPostgresRollbackServing(
			rows[0],
			key,
			revision,
			ref,
			bound,
			switched,
			authorization,
		)
		if err != nil || stored.Observation != observation || at.Before(stored.RecordedAt) {
			return zero, conflict("Managed PostgreSQL rollback serving replay differs from its first receipt")
		}
		return PreparedManagedPostgresRollbackServing{
			PreparedReceipt: PreparedReceipt{Change: workqueue.Change{Conditions: authorization.conditions},
				ReplayRevision: rows[0].ModRevision},
			Proof: proof,
		}, nil
	}
	if rows[0] != nil || !liveManagedPostgresRollbackCheckpoint(view, 4, at) {
		return zero, conflict(
			"Managed PostgreSQL rollback serving readback requires its active reverse switch checkpoint",
		)
	}
	if err := validateManagedPostgresRollbackServing(view, switched, authorization, observation, at); err != nil {
		return zero, err
	}
	stored := storedManagedPostgresRollbackServing{
		Attempt:     environmentprojection.BackingPostgresRollbackAttempt(ref),
		Observation: observation,
		RecordedAt:  at,
	}
	prepared, proof, err := prepareManagedPostgresRollbackCheckpoint(
		ref,
		bound,
		change.VerifyOriginalServing,
		5,
		at,
		authorization.conditions,
		key,
		managedPostgresRollbackServingKind,
		stored,
	)
	if err != nil {
		return zero, err
	}
	return PreparedManagedPostgresRollbackServing{PreparedReceipt: PreparedReceipt{Change: prepared}, Proof: proof}, nil
}

func validateManagedPostgresRollbackServing(
	view workqueue.ResumeView,
	switched managedPostgresRollbackSwitchedDelivery,
	authorization managedPostgresRollbackServingAuthorization,
	observation executionplan.ManagedPostgresRollbackServingObservation,
	recordedAt time.Time,
) error {
	seen := observation.Readback.ObservedAt
	if !executionplan.ValidManagedPostgresRollbackServingRecordTime(view.Attempt.Attempt, observation, recordedAt) ||
		seen.Before(authorization.dispatch.RecordedAt) ||
		recordedAt.Sub(seen) > 30*time.Second {
		return conflict("Managed PostgreSQL rollback requires a fresh serving readback after policy admission")
	}
	if observation.Recovery != (executionplan.ManagedPostgresRollbackServingRecovery{}) {
		return executionplan.ValidateManagedPostgresRollbackServingRecoveryObservation(
			view.Attempt.Attempt,
			switched.delivery,
			managedPostgresRollbackReadbackAdmission(authorization),
			observation,
		)
	}
	if !recordedAt.Before(view.Work.Task.Task.Deadline) {
		return conflict("Managed PostgreSQL rollback serving readback is outside its original Task window")
	}
	return executionplan.ValidateManagedPostgresRollbackServingObservation(view.Attempt.Attempt, switched.delivery,
		managedPostgresRollbackReadbackAdmission(authorization),
		authorization.dispatch.Before, observation)
}

func openManagedPostgresRollbackServing(
	row *keyvalue.KeyValue,
	key string,
	revision int64,
	ref AttemptRef,
	bound managedPostgresRollbackAssignment,
	switched managedPostgresRollbackSwitchedDelivery,
	authorization managedPostgresRollbackServingAuthorization,
) (storedManagedPostgresRollbackServing, workexecution.Input, error) {
	var zero storedManagedPostgresRollbackServing
	var noProof workexecution.Input
	stored, err := decode[storedManagedPostgresRollbackServing](managedPostgresRollbackServingKind, row, key, revision)
	checkpoint := bound.view.Checkpoint
	if err != nil || row.Version != 1 || checkpoint.Record == nil || checkpoint.Record.Sequence != 5 ||
		row.ModRevision != checkpoint.Revision ||
		authorization.dispatchRevision <= 0 ||
		row.ModRevision <= authorization.dispatchRevision ||
		AttemptRef(stored.Attempt) != ref ||
		!stored.RecordedAt.Equal(checkpoint.Record.RecordedAt) {
		return zero, noProof, conflict("Managed PostgreSQL rollback serving receipt differs from its checkpoint")
	}
	proof := evidence(row.Value, bound.progress.Plan)
	if proof != checkpoint.Record.Evidence {
		return zero, noProof, conflict("Managed PostgreSQL rollback serving checkpoint has different evidence")
	}
	if err := validateManagedPostgresRollbackServing(bound.view, switched, authorization, stored.Observation, stored.RecordedAt); err != nil {
		return zero, noProof, err
	}
	return stored, proof, nil
}

func (repository *Repository) managedPostgresRollbackServingDelivery(
	ctx context.Context,
	ref AttemptRef,
	revision int64,
	bound managedPostgresRollbackAssignment,
	switched managedPostgresRollbackSwitchedDelivery,
) (executionplan.ManagedPostgresRollbackAssignment, error) {
	var zero executionplan.ManagedPostgresRollbackAssignment
	key := managedPostgresRollbackServingKey(ref.WorkID)
	rows, err := repository.readExact(ctx, revision, key)
	if err != nil {
		return zero, err
	}
	defer keyvalue.ClearValues(rows)
	delivery, checkpoint := switched.delivery, bound.view.Checkpoint
	if checkpoint.Record == nil || checkpoint.Record.Sequence < 5 {
		if rows[0] != nil {
			return zero, conflict("Managed PostgreSQL rollback has serving evidence without its checkpoint")
		}
		return delivery, nil
	}
	authorization, err := repository.readManagedPostgresRollbackServingAuthorization(
		ctx,
		ref,
		revision,
		bound,
		switched,
	)
	if err != nil {
		return zero, err
	}
	serving, proof, err := openManagedPostgresRollbackServing(
		rows[0],
		key,
		revision,
		ref,
		bound,
		switched,
		authorization,
	)
	if err != nil {
		return zero, err
	}
	delivery.Serving, delivery.ServingProof = &serving.Observation, proof
	delivery.ServingRevision, delivery.CheckpointRevision = checkpoint.Revision, checkpoint.Revision
	return delivery, nil
}
