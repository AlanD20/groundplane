package backingchange

import (
	"context"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/backupruntime"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

const postgresReplicationWriterDrainObservationKind = "backing-change-postgres-replication-writer-drain-observation"

type storedPostgresReplicationWriterDrainObservation struct {
	Attempt     AttemptRef                                       `json:"attempt"`
	Observation change.PostgresReplicationWriterDrainObservation `json:"observation"`
	RecordedAt  time.Time                                        `json:"recorded_at"`
}

type PreparedPostgresReplicationWriterDrainObservation struct {
	Change         workqueue.Change
	Observation    change.PostgresReplicationWriterDrainObservation
	Evidence       workexecution.Input
	RecordedAt     time.Time
	ReplayRevision int64
	Grant          *change.PostgresReplicationWriterDrainGrant
	Isolation      PreparedPostgresReplicationWriterFenceObservation
}

func postgresReplicationWriterDrainObservationKey(workID string) string {
	return StateKey(workID) + "/postgres-replication-writer-drain-observation"
}

// PreparePostgresReplicationWriterDrainObservation seals a fresh empty
// census either after the consumed drain or as a proved no-op. Neither path
// advances the WAL cutoff or authorizes another SQL operation.
func (repository *Repository) PreparePostgresReplicationWriterDrainObservation(
	ctx context.Context,
	ref AttemptRef,
	revision, fenceRevision int64,
	request *change.PostgresReplicationWriterDrainObservation,
	at time.Time,
) (PreparedPostgresReplicationWriterDrainObservation, error) {
	var zero PreparedPostgresReplicationWriterDrainObservation
	scope, err := repository.loadPostgresReplicationWriterDrainScope(ctx, ref, revision, fenceRevision, at)
	if err != nil {
		return zero, err
	}
	grantKey, key := postgresReplicationWriterDrainKey(
		ref.WorkID,
	), postgresReplicationWriterDrainObservationKey(
		ref.WorkID,
	)
	rows, err := repository.readExact(ctx, revision, grantKey, key)
	if err != nil {
		return zero, err
	}
	defer keyvalue.ClearValues(rows)
	guards, err := postgresReplicationStandbyGuards(scope.fence.Change.Conditions, grantKey, rows[0])
	if err != nil {
		return zero, err
	}
	guards, err = postgresReplicationStandbyGuards(guards, key, rows[1])
	if err != nil {
		return zero, err
	}
	prepared := PreparedPostgresReplicationWriterDrainObservation{
		Change:    workqueue.Change{Conditions: guards},
		Isolation: scope.fence,
	}
	earliest, grantRevision := scope.fence.RecordedAt, int64(0)
	if rows[0] != nil {
		grant, err := openPostgresReplicationWriterDrain(ref, revision, rows[0], scope, at)
		if err != nil {
			return zero, err
		}
		earliest, grantRevision, prepared.Grant = grant.AdmittedAt, grant.Revision, &grant
	}
	row := rows[1]
	if row != nil {
		saved, err := decode[storedPostgresReplicationWriterDrainObservation](
			postgresReplicationWriterDrainObservationKind,
			row,
			key,
			revision,
		)
		if err != nil || row.Version != 1 || row.ModRevision <= max(scope.intent.IsolationRevision, grantRevision) ||
			saved.Attempt != ref || saved.RecordedAt.After(at) ||
			request != nil && *request != saved.Observation {
			return zero, invalidPostgresReplicationWriterFence()
		}
		proof, err := validatePostgresReplicationWriterDrainObservation(
			saved.Observation,
			scope.intent,
			grantRevision,
			earliest,
			saved.RecordedAt,
		)
		if err != nil {
			return zero, err
		}
		prepared.Observation, prepared.RecordedAt, prepared.ReplayRevision = saved.Observation, saved.RecordedAt, row.ModRevision
		prepared.Evidence = proof
		return prepared, nil
	}
	if request == nil || !scope.pending() {
		return zero, invalidPostgresReplicationWriterFence()
	}
	proof, err := validatePostgresReplicationWriterDrainObservation(*request, scope.intent, grantRevision, earliest, at)
	if err != nil {
		return zero, err
	}
	raw, err := encode(postgresReplicationWriterDrainObservationKind, storedPostgresReplicationWriterDrainObservation{
		Attempt: ref, Observation: *request, RecordedAt: at,
	})
	if err != nil {
		return zero, err
	}
	prepared.Change.Mutations = []keyvalue.Mutation{{Type: keyvalue.MutationPut, Key: key, Value: raw}}
	prepared.Observation, prepared.RecordedAt, prepared.Evidence = *request, at, proof
	return prepared, nil
}

func (repository *Repository) ReadPostgresReplicationWriterDrainObservation(
	ctx context.Context,
	ref AttemptRef,
	revision, fenceRevision int64,
	at time.Time,
) (PreparedPostgresReplicationWriterDrainObservation, error) {
	return repository.PreparePostgresReplicationWriterDrainObservation(ctx, ref, revision, fenceRevision, nil, at)
}

func validatePostgresReplicationWriterDrainObservation(observation change.PostgresReplicationWriterDrainObservation,
	intent change.PostgresReplicationWriterDrainIntent, grantRevision int64, earliest, at time.Time,
) (workexecution.Input, error) {
	if observation.Intent != intent || observation.GrantRevision != grantRevision ||
		!backupruntime.ValidBackupRuntimeInstant(at) || observation.ObservedAt.Before(earliest) ||
		observation.ObservedAt.After(
			at,
		) || at.Sub(observation.ObservedAt) > postgresReplicationWriterFencePreflightAge {
		return workexecution.Input{}, invalidPostgresReplicationWriterFence()
	}
	return observation.Reference()
}
