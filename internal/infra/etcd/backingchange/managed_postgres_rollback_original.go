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
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

const managedPostgresRollbackOriginalKind = "backing-change-managed-postgres-rollback-original"

type storedManagedPostgresRollbackOriginal struct {
	Attempt     AttemptRef                                               `json:"attempt"`
	Observation executionplan.ManagedPostgresRollbackOriginalObservation `json:"observation"`
	RecordedAt  time.Time                                                `json:"recorded_at"`
}

type managedPostgresRollbackOriginal struct {
	record   storedManagedPostgresRollbackOriginal
	revision int64
	proof    workexecution.Input
	lease    keyvalue.Condition
}

type ManagedPostgresRollbackOriginalMaterial struct {
	Assignment executionplan.ManagedPostgresRollbackAssignment
	Artifact   []byte
	Conditions []keyvalue.Condition
}

type PreparedManagedPostgresRollbackOriginal struct {
	PreparedReceipt
	Proof workexecution.Input
}

func managedPostgresRollbackOriginalKey(workID string) string {
	return managedPostgresRollbackStateKey(workID) + "/verified-original"
}

// ReadManagedPostgresRollbackOriginalMaterial exposes retained bytes only
// while the exact running Agent owns the committed fence. The authenticated
// channel adds its guards before returning the bytes.
func (repository *Repository) ReadManagedPostgresRollbackOriginalMaterial(
	ctx context.Context,
	ref AttemptRef,
	revision, fenceRevision int64,
	fenceProof workexecution.Input,
	at time.Time,
) (ManagedPostgresRollbackOriginalMaterial, error) {
	var zero ManagedPostgresRollbackOriginalMaterial
	bound, err := repository.readManagedPostgresRollbackAssignment(ctx, ref, revision)
	if err != nil {
		return zero, err
	}
	defer clearManagedPostgresRollbackSource(&bound.source)
	if !liveManagedPostgresRollbackCheckpoint(bound.view, 1, at) {
		return zero, conflict("Managed PostgreSQL rollback artifact requires an active stopped-pair checkpoint")
	}
	fence, err := repository.readManagedPostgresRollbackFencedDelivery(ctx, ref, revision, bound)
	if err != nil {
		return zero, err
	}
	if fenceRevision <= 0 || fenceRevision != fence.delivery.FenceRevision || fenceProof != fence.delivery.FenceProof ||
		at.Before(fence.recordedAt) {
		return zero, conflict("Managed PostgreSQL rollback artifact request differs from the committed fence")
	}
	if saved, err := repository.readManagedPostgresRollbackOriginal(ctx, ref, revision, bound, fence); err != nil ||
		saved.revision != 0 {
		return zero, conflict("Managed PostgreSQL rollback artifact requires unverified retained runtime")
	}
	artifact := bound.source.OriginalApplied.ComposeArtifact
	if len(artifact) == 0 || managedRollbackArtifactSHA(artifact) != fence.delivery.Original.PrimaryArtifactSHA256 {
		return zero, conflict("Managed PostgreSQL rollback retained artifact differs from the reviewed original")
	}
	return ManagedPostgresRollbackOriginalMaterial{Assignment: fence.delivery, Artifact: slices.Clone(artifact),
		Conditions: append(
			fence.conditions,
			keyvalue.Condition{Key: managedPostgresRollbackOriginalKey(ref.WorkID)},
		)}, nil
}

// PrepareManagedPostgresRollbackOriginal records exact retained-image and
// applied-configuration readback. The second checkpoint cannot itself start
// the original or change routing.
func (repository *Repository) PrepareManagedPostgresRollbackOriginal(
	ctx context.Context,
	ref AttemptRef,
	revision int64,
	observation executionplan.ManagedPostgresRollbackOriginalObservation,
	at time.Time,
) (PreparedManagedPostgresRollbackOriginal, error) {
	var zero PreparedManagedPostgresRollbackOriginal
	bound, err := repository.readManagedPostgresRollbackAssignment(ctx, ref, revision)
	if err != nil {
		return zero, err
	}
	defer clearManagedPostgresRollbackSource(&bound.source)
	fence, err := repository.readManagedPostgresRollbackFencedDelivery(ctx, ref, revision, bound)
	if err != nil {
		return zero, err
	}
	if fence.delivery.Fenced == nil ||
		observation.Recovery != (executionplan.ManagedPostgresRollbackServingRecovery{}) ||
		!recordcodec.IsCanonicalUTC(at) ||
		at.Before(observation.ObservedAt) {
		return zero, conflict("Managed PostgreSQL rollback original verification requires an observed, committed fence")
	}
	original, err := repository.readManagedPostgresRollbackOriginal(ctx, ref, revision, bound, fence)
	if err != nil {
		return zero, err
	}
	key := managedPostgresRollbackOriginalKey(ref.WorkID)
	guards := append(fence.conditions, keyvalue.Condition{Key: key, ModRevision: original.revision})
	if original.revision != 0 {
		if original.record.Observation != observation || at.Before(original.record.RecordedAt) {
			return zero, conflict("Managed PostgreSQL rollback original verification differs from the first receipt")
		}
		return PreparedManagedPostgresRollbackOriginal{
			PreparedReceipt: PreparedReceipt{Change: workqueue.Change{Conditions: guards},
				ReplayRevision: original.revision},
			Proof: original.proof,
		}, nil
	}
	if !liveManagedPostgresRollbackCheckpoint(bound.view, 1, at) {
		return zero, conflict("Managed PostgreSQL rollback original verification requires its active fence checkpoint")
	}
	if err := validateManagedPostgresRollbackOriginal(bound.view.Attempt.Attempt, fence, observation, at); err != nil {
		return zero, err
	}
	return prepareManagedPostgresRollbackOriginal(ref, bound, observation, at, guards)
}

func prepareManagedPostgresRollbackOriginal(ref AttemptRef, bound managedPostgresRollbackAssignment,
	observation executionplan.ManagedPostgresRollbackOriginalObservation, at time.Time, guards []keyvalue.Condition,
) (PreparedManagedPostgresRollbackOriginal, error) {
	var zero PreparedManagedPostgresRollbackOriginal
	stored := storedManagedPostgresRollbackOriginal{Attempt: ref, Observation: observation, RecordedAt: at}
	raw, err := encode(managedPostgresRollbackOriginalKind, stored)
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
			AttemptID: ref.AttemptID, Sequence: 2, RecordedAt: at, Evidence: proof,
			StageID: postgresRollbackStageID(view.Work.Task.Task, change.VerifyOriginal),
		},
	)
	if err != nil {
		return zero, err
	}
	defer keyvalue.ClearMutationValues(checkpoint.Mutations)
	prepared, err := workqueue.JoinChanges(
		checkpoint,
		workqueue.Change{Conditions: guards, Mutations: []keyvalue.Mutation{
			{Type: keyvalue.MutationPut, Key: managedPostgresRollbackOriginalKey(ref.WorkID), Value: raw},
		}},
	)
	if err != nil {
		return zero, err
	}
	if err := validatePostgresRollbackCheckpointBounds(prepared.Conditions, prepared.Mutations); err != nil {
		return zero, err
	}
	prepared.Mutations = keyvalue.CloneMutations(prepared.Mutations)
	return PreparedManagedPostgresRollbackOriginal{
		PreparedReceipt: PreparedReceipt{Change: prepared},
		Proof:           proof,
	}, nil
}

func (repository *Repository) readManagedPostgresRollbackOriginal(ctx context.Context, ref AttemptRef, revision int64,
	bound managedPostgresRollbackAssignment, fence managedPostgresRollbackFencedDelivery,
) (managedPostgresRollbackOriginal, error) {
	var zero managedPostgresRollbackOriginal
	key := managedPostgresRollbackOriginalKey(ref.WorkID)
	rows, err := repository.readExact(ctx, revision, key)
	if err != nil {
		return zero, err
	}
	defer keyvalue.ClearValues(rows)
	row, checkpoint := rows[0], bound.view.Checkpoint
	if checkpoint.Record == nil || checkpoint.Record.Sequence == 1 {
		if row != nil {
			return zero, conflict("Managed PostgreSQL rollback has original verification without its checkpoint")
		}
		return zero, nil
	}
	stored, err := decode[storedManagedPostgresRollbackOriginal](
		managedPostgresRollbackOriginalKind,
		row,
		key,
		revision,
	)
	if err != nil || row.Version != 1 || row.ModRevision > checkpoint.Revision ||
		row.ModRevision <= fence.delivery.FenceRevision || stored.Attempt != ref || stored.RecordedAt.After(checkpoint.Record.RecordedAt) {
		return zero, conflict("Managed PostgreSQL rollback original verification differs from its checkpoint")
	}
	proof := evidence(row.Value, bound.progress.Plan)
	if proof == fence.delivery.FenceProof ||
		checkpoint.Record.Sequence == 2 &&
			(row.ModRevision != checkpoint.Revision || proof != checkpoint.Record.Evidence ||
				!stored.RecordedAt.Equal(checkpoint.Record.RecordedAt)) || checkpoint.Record.Sequence > 2 && row.ModRevision >= checkpoint.Revision {
		return zero, conflict("Managed PostgreSQL rollback original verification has substituted evidence")
	}
	if err := validateManagedPostgresRollbackOriginal(bound.view.Attempt.Attempt, fence, stored.Observation, stored.RecordedAt); err != nil {
		return zero, err
	}
	result := managedPostgresRollbackOriginal{record: stored, revision: row.ModRevision, proof: proof}
	if recovery := stored.Observation.Recovery; recovery != (executionplan.ManagedPostgresRollbackServingRecovery{}) {
		guard, err := repository.verifyManagedPostgresRollbackOriginalRecovery(ctx, ref, revision, fence, recovery)
		if err != nil || guard.ModRevision >= row.ModRevision {
			return zero, conflict("Managed PostgreSQL rollback original readback differs from its replacement lease")
		}
		result.lease = guard
	}
	return result, nil
}

func validateManagedPostgresRollbackOriginal(attempt workexecution.Attempt, fence managedPostgresRollbackFencedDelivery,
	observation executionplan.ManagedPostgresRollbackOriginalObservation, recordedAt time.Time,
) error {
	if !executionplan.ValidManagedPostgresRollbackOriginalRecordTime(attempt, observation, recordedAt) ||
		observation.ObservedAt.Before(
			fence.recordedAt,
		) || recordedAt.Sub(observation.ObservedAt) > postgresRollbackPreflightAge {
		return conflict(
			"Managed PostgreSQL rollback original verification requires fresh readback after the committed fence",
		)
	}
	if observation.Recovery != (executionplan.ManagedPostgresRollbackServingRecovery{}) {
		return executionplan.ValidateManagedPostgresRollbackOriginalRecoveryObservation(
			attempt,
			fence.delivery,
			observation,
		)
	}
	return executionplan.ValidateManagedPostgresRollbackOriginalObservation(attempt, fence.delivery, observation)
}

func liveManagedPostgresRollbackCheckpoint(view workqueue.ResumeView, sequence uint64, at time.Time) bool {
	checkpoint := view.Checkpoint.Record
	attempt := view.Attempt.Attempt
	return view.Work.Item.Item.Phase == workexecution.Running && checkpoint != nil && checkpoint.Sequence == sequence &&
		attempt.StartedAt != nil && recordcodec.IsCanonicalUTC(at) && !at.Before(checkpoint.RecordedAt) &&
		at.Before(attempt.Deadline) && at.Before(view.Work.Task.Task.Deadline)
}
