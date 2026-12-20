package backingchange

import (
	"context"
	"time"

	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/recordcodec"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

const managedPostgresRollbackFencedKind = "backing-change-managed-postgres-rollback-fenced"

type storedManagedPostgresRollbackFenced struct {
	Attempt          AttemptRef                                             `json:"attempt"`
	Observation      executionplan.ManagedPostgresRollbackFencedObservation `json:"observation"`
	DisabledRevision int64                                                  `json:"disabled_revision"`
	ShutdownRevision int64                                                  `json:"shutdown_revision"`
	RecordedAt       time.Time                                              `json:"recorded_at"`
}

type PreparedManagedPostgresRollbackFenced struct {
	PreparedReceipt
	Proof workexecution.Input
}

func managedPostgresRollbackFencedKey(workID string) string {
	return managedPostgresRollbackStateKey(workID) + "/fence-current-receipt"
}

// PrepareManagedPostgresRollbackFenced co-commits the exact stopped-pair
// receipt and the first native checkpoint. Start authority for the retained
// primary is issued separately after independently reopening this receipt.
func (repository *Repository) PrepareManagedPostgresRollbackFenced(ctx context.Context, ref AttemptRef, revision int64,
	observation executionplan.ManagedPostgresRollbackFencedObservation, at time.Time,
) (PreparedManagedPostgresRollbackFenced, error) {
	var zero PreparedManagedPostgresRollbackFenced
	bound, err := repository.readManagedPostgresRollbackAssignment(ctx, ref, revision)
	if err != nil {
		return zero, err
	}
	defer clearManagedPostgresRollbackSource(&bound.source)
	if observation.Recovery != (executionplan.ManagedPostgresRollbackServingRecovery{}) ||
		!recordcodec.IsCanonicalUTC(at) || at.Before(observation.ObservedAt) {
		return zero, conflict("Managed PostgreSQL rollback fence report must follow the physical observation")
	}
	if checkpoint := bound.view.Checkpoint.Record; checkpoint != nil {
		if at.Before(checkpoint.RecordedAt) {
			return zero, conflict("Managed PostgreSQL rollback fence replay predates its receipt")
		}
		fenced, err := repository.readManagedPostgresRollbackFencedDelivery(ctx, ref, revision, bound)
		if err != nil {
			return zero, err
		}
		if fenced.delivery.Fenced == nil || *fenced.delivery.Fenced != observation {
			return zero, conflict("Managed PostgreSQL rollback fence replay differs from the original receipt")
		}
		return PreparedManagedPostgresRollbackFenced{
			PreparedReceipt: PreparedReceipt{Change: workqueue.Change{Conditions: fenced.conditions},
				ReplayRevision: fenced.delivery.FenceRevision},
			Proof: fenced.delivery.FenceProof,
		}, nil
	}
	delivery, err := repository.managedPostgresRollbackPreflightDelivery(ctx, ref, revision, bound)
	if err != nil {
		return zero, err
	}
	closure, err := repository.readManagedPostgresRollbackFenceClosure(ctx, ref, revision, bound, at)
	if err != nil {
		return zero, err
	}
	key := managedPostgresRollbackFencedKey(ref.WorkID)
	values, err := repository.readExact(ctx, revision, key)
	if err != nil {
		return zero, err
	}
	defer keyvalue.ClearValues(values)
	guards := append(closure.grant.conditions, closure.actions.Conditions...)
	guards = append(guards, keyvalue.Condition{Key: key, ModRevision: rollbackOptionalRevision(values[0])})
	if values[0] != nil {
		return zero, conflict("Managed PostgreSQL rollback has a fence receipt without its native checkpoint")
	}
	if err := validateManagedPostgresRollbackFenced(bound, delivery, closure, observation, at); err != nil {
		return zero, err
	}
	return prepareManagedPostgresRollbackFenced(ref, bound, closure, observation, at, guards)
}

type managedPostgresRollbackFenceClosure struct {
	grant   managedPostgresRollbackFence
	actions postgresFenceActions
}

func (repository *Repository) readManagedPostgresRollbackFenceClosure(
	ctx context.Context,
	ref AttemptRef,
	revision int64,
	bound managedPostgresRollbackAssignment,
	recordedAt time.Time,
) (managedPostgresRollbackFenceClosure, error) {
	grant, err := repository.readManagedPostgresRollbackFence(ctx, ref, revision, bound, recordedAt)
	if err != nil {
		return managedPostgresRollbackFenceClosure{}, err
	}
	if grant.revision <= 0 {
		return managedPostgresRollbackFenceClosure{}, conflict(
			"Managed PostgreSQL rollback requires a committed fence grant",
		)
	}
	actions, err := repository.readManagedPostgresRollbackFenceActions(ctx, ref, revision, grant)
	if err != nil {
		return managedPostgresRollbackFenceClosure{}, err
	}
	if actions.DisabledRevision <= grant.revision || actions.ShutdownRevision <= actions.DisabledRevision {
		return managedPostgresRollbackFenceClosure{}, conflict(
			"Managed PostgreSQL rollback requires both ordered fence admissions",
		)
	}
	return managedPostgresRollbackFenceClosure{grant: grant, actions: actions}, nil
}

func validateManagedPostgresRollbackFenced(
	bound managedPostgresRollbackAssignment,
	delivery executionplan.ManagedPostgresRollbackAssignment,
	closure managedPostgresRollbackFenceClosure,
	observation executionplan.ManagedPostgresRollbackFencedObservation,
	recordedAt time.Time,
) error {
	grant := closure.grant
	if observation.GrantRevision != grant.revision || observation.PreflightEvidence != grant.record.PreflightProof ||
		!executionplan.ValidManagedPostgresRollbackFencedRecordTime(
			bound.view.Attempt.Attempt,
			observation,
			recordedAt,
		) ||
		recordedAt.Sub(observation.ObservedAt) > 30*time.Second {
		return conflict("Managed PostgreSQL rollback fence readback differs from its grant or observation window")
	}
	if observation.Recovery != (executionplan.ManagedPostgresRollbackServingRecovery{}) {
		if observation.PreflightRevision != grant.record.PreflightRevision ||
			observation.DisabledRevision != closure.actions.DisabledRevision ||
			observation.ShutdownRevision != closure.actions.ShutdownRevision ||
			!observation.ShutdownAdmittedAt.Equal(closure.actions.ShutdownAt) {
			return conflict("Managed PostgreSQL rollback recovered fence differs from its ordered actions")
		}
		if takeover := closure.actions.ShutdownTakeover; takeover != nil {
			if observation.Takeover != *takeover {
				return conflict("Managed PostgreSQL rollback fenced readback changed the historical shutdown takeover")
			}
		} else if observation.Takeover != (executionplan.ManagedPostgresRollbackShutdownTakeoverScope{}) ||
			!observation.Candidate.FinishedAt.Before(grant.deadline) {
			return conflict("Managed PostgreSQL rollback fenced readback is outside its original shutdown admission")
		}
		return executionplan.ValidateManagedPostgresRollbackFencedRecoveryObservation(
			bound.view.Attempt.Attempt,
			delivery,
			managedPostgresRollbackFencedReadbackAdmission(closure),
			observation,
		)
	}
	return executionplan.ValidateManagedPostgresRollbackFencedObservation(
		bound.view.Attempt.Attempt,
		delivery,
		executionplan.ManagedPostgresRollbackFenceAdmission{
			Effect:     grant.record.Effect,
			Revision:   grant.revision,
			AdmittedAt: grant.record.RecordedAt,
		},
		observation,
	)
}

func prepareManagedPostgresRollbackFenced(
	ref AttemptRef,
	bound managedPostgresRollbackAssignment,
	closure managedPostgresRollbackFenceClosure,
	observation executionplan.ManagedPostgresRollbackFencedObservation,
	at time.Time,
	guards []keyvalue.Condition,
) (PreparedManagedPostgresRollbackFenced, error) {
	var zero PreparedManagedPostgresRollbackFenced
	stored := storedManagedPostgresRollbackFenced{Attempt: ref, Observation: observation, RecordedAt: at,
		DisabledRevision: closure.actions.DisabledRevision, ShutdownRevision: closure.actions.ShutdownRevision}
	raw, err := encode(managedPostgresRollbackFencedKind, stored)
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
			AttemptID: ref.AttemptID, Sequence: 1, RecordedAt: at, Evidence: proof, StageID: postgresRollbackFenceStageID(view.Work.Task.Task),
		},
	)
	if err != nil {
		return zero, err
	}
	defer keyvalue.ClearMutationValues(checkpoint.Mutations)
	prepared, err := workqueue.JoinChanges(
		checkpoint,
		workqueue.Change{Conditions: guards, Mutations: []keyvalue.Mutation{
			{Type: keyvalue.MutationPut, Key: managedPostgresRollbackFencedKey(ref.WorkID), Value: raw},
		}},
	)
	if err != nil {
		return zero, err
	}
	if err := validatePostgresRollbackCheckpointBounds(prepared.Conditions, prepared.Mutations); err != nil {
		return zero, err
	}
	prepared.Mutations = keyvalue.CloneMutations(prepared.Mutations)
	return PreparedManagedPostgresRollbackFenced{PreparedReceipt: PreparedReceipt{Change: prepared}, Proof: proof}, nil
}

func verifyManagedPostgresRollbackFenced(
	row *keyvalue.KeyValue,
	ref AttemptRef,
	bound managedPostgresRollbackAssignment,
	delivery executionplan.ManagedPostgresRollbackAssignment,
	closure managedPostgresRollbackFenceClosure,
	stored storedManagedPostgresRollbackFenced,
) (workexecution.Input, error) {
	var zero workexecution.Input
	checkpoint := bound.view.Checkpoint
	if row.Version != 1 || checkpoint.Record == nil || checkpoint.Revision < row.ModRevision ||
		row.ModRevision <= closure.actions.ShutdownRevision || stored.Attempt != ref ||
		stored.DisabledRevision != closure.actions.DisabledRevision || stored.ShutdownRevision != closure.actions.ShutdownRevision ||
		stored.RecordedAt.After(checkpoint.Record.RecordedAt) {
		return zero, conflict("Managed PostgreSQL rollback fence receipt differs from its committed checkpoint")
	}
	proof := evidence(row.Value, bound.progress.Plan)
	if checkpoint.Record.Sequence == 1 &&
		(checkpoint.Revision != row.ModRevision || proof != checkpoint.Record.Evidence ||
			!stored.RecordedAt.Equal(checkpoint.Record.RecordedAt)) ||
		checkpoint.Record.Sequence > 1 && checkpoint.Revision <= row.ModRevision {
		return zero, conflict("Managed PostgreSQL rollback checkpoint has different fence evidence")
	}
	if err := validateManagedPostgresRollbackFenced(bound, delivery, closure, stored.Observation, stored.RecordedAt); err != nil {
		return zero, err
	}
	return proof, nil
}
