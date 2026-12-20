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

const postgresReplicationWriterFenceObservationKind = "backing-change-postgres-replication-writer-fence-observation"

type storedPostgresReplicationWriterFenceObservation struct {
	Attempt     AttemptRef                                       `json:"attempt"`
	Observation change.PostgresReplicationWriterFenceObservation `json:"observation"`
	RecordedAt  time.Time                                        `json:"recorded_at"`
}

type PreparedPostgresReplicationWriterFenceObservation struct {
	Change         workqueue.Change
	Observation    change.PostgresReplicationWriterFenceObservation
	Evidence       workexecution.Input
	RecordedAt     time.Time
	ReplayRevision int64
	Grant          change.PostgresReplicationWriterFenceGrant
	Standby        change.PostgresReplicationVerifiedStandby
}

func postgresReplicationWriterFenceObservationKey(workID string) string {
	return StateKey(workID) + "/postgres-replication-writer-fence-observation"
}

// PreparePostgresReplicationWriterFenceObservation records physical exclusion
// without advancing FenceOriginal. The WAL cutoff requires a separate receipt.
func (repository *Repository) PreparePostgresReplicationWriterFenceObservation(
	ctx context.Context,
	ref AttemptRef,
	revision, fenceRevision int64,
	observation *change.PostgresReplicationWriterFenceObservation,
	at time.Time,
) (PreparedPostgresReplicationWriterFenceObservation, error) {
	var zero PreparedPostgresReplicationWriterFenceObservation
	loaded, err := repository.load(ctx, ref, revision)
	if err != nil {
		return zero, err
	}
	if len(loaded.state.Cutover.Receipts) >= 2 {
		read, err := repository.readHistoricalPostgresReplicationWriterFenceObservation(
			ctx,
			ref,
			loaded,
			fenceRevision,
			at,
		)
		if err != nil {
			return zero, err
		}
		if observation != nil && *observation != read.Observation {
			return zero, invalidPostgresReplicationWriterFence()
		}
		return read, nil
	}
	admission, err := repository.PreparePostgresReplicationWriterFence(ctx, ref, revision, fenceRevision, nil, nil, at)
	if err != nil {
		return zero, err
	}
	key := postgresReplicationWriterFenceObservationKey(ref.WorkID)
	rows, err := repository.readExact(ctx, revision, key)
	if err != nil {
		return zero, err
	}
	defer keyvalue.ClearValues(rows)
	row := rows[0]
	guards, err := postgresReplicationStandbyGuards(admission.Change.Conditions, key, row)
	if err != nil {
		return zero, err
	}
	if row != nil {
		return openPostgresReplicationWriterFenceObservation(ref, revision, row, admission, guards, observation, at)
	}
	if observation == nil || observation.Recovery != (change.PostgresReplicationWriterIsolationRecovery{}) ||
		!validPostgresReplicationWriterFenceObservation(*observation, admission.Grant, at) {
		return zero, invalidPostgresReplicationWriterFence()
	}
	restart, _, err := repository.readPostgresReplicationWriterRestartExclusion(ctx, ref, loaded, fenceRevision, at)
	if err != nil {
		return zero, err
	}
	if restart.ReplayRevision <= admission.Grant.Revision || restart.Grant != admission.Grant ||
		observation.ObservedAt.Before(restart.RecordedAt) {
		return zero, invalidPostgresReplicationWriterFence()
	}
	guards, err = JoinPostgresCredentialReadConditions(guards, restart.Conditions)
	if err != nil {
		return zero, err
	}
	proof, err := observation.Reference()
	if err != nil {
		return zero, err
	}
	raw, err := encode(postgresReplicationWriterFenceObservationKind, storedPostgresReplicationWriterFenceObservation{
		Attempt: ref, Observation: *observation, RecordedAt: at,
	})
	if err != nil {
		return zero, err
	}
	return PreparedPostgresReplicationWriterFenceObservation{Observation: *observation, Evidence: proof, RecordedAt: at,
		Grant: admission.Grant, Standby: admission.Standby, Change: workqueue.Change{Conditions: guards,
			Mutations: []keyvalue.Mutation{{Type: keyvalue.MutationPut, Key: key, Value: raw}}}}, nil
}

// ReadPostgresReplicationWriterFenceObservation opens an exact committed
// disconnect for cutoff capture or the following VerifyFinalData read.
func (repository *Repository) ReadPostgresReplicationWriterFenceObservation(
	ctx context.Context,
	ref AttemptRef,
	revision, fenceRevision int64,
	at time.Time,
) (PreparedPostgresReplicationWriterFenceObservation, error) {
	return repository.PreparePostgresReplicationWriterFenceObservation(ctx, ref, revision, fenceRevision, nil, at)
}

func openPostgresReplicationWriterFenceObservation(
	ref AttemptRef,
	revision int64,
	row *keyvalue.KeyValue,
	admission PreparedPostgresReplicationWriterFence,
	guards []keyvalue.Condition,
	observation *change.PostgresReplicationWriterFenceObservation,
	at time.Time,
) (PreparedPostgresReplicationWriterFenceObservation, error) {
	var zero PreparedPostgresReplicationWriterFenceObservation
	key := postgresReplicationWriterFenceObservationKey(ref.WorkID)
	saved, err := decode[storedPostgresReplicationWriterFenceObservation](
		postgresReplicationWriterFenceObservationKind,
		row,
		key,
		revision,
	)
	if err != nil || row.Version != 1 || row.ModRevision <= admission.ReplayRevision || saved.Attempt != ref ||
		saved.RecordedAt.After(
			at,
		) || !validPostgresReplicationWriterFenceObservation(saved.Observation, admission.Grant, saved.RecordedAt) ||
		observation != nil && *observation != saved.Observation {
		return zero, invalidPostgresReplicationWriterFence()
	}
	proof, err := saved.Observation.Reference()
	if err != nil {
		return zero, err
	}
	return PreparedPostgresReplicationWriterFenceObservation{
		Observation:    saved.Observation,
		Evidence:       proof,
		RecordedAt:     saved.RecordedAt,
		ReplayRevision: row.ModRevision,
		Grant:          admission.Grant,
		Standby:        admission.Standby,
		Change:         workqueue.Change{Conditions: guards},
	}, nil
}

func validPostgresReplicationWriterFenceObservation(observation change.PostgresReplicationWriterFenceObservation,
	grant change.PostgresReplicationWriterFenceGrant, at time.Time,
) bool {
	return grant.Replay && observation.Intent == grant.Preflight.Intent &&
		observation.GrantRevision == grant.Revision &&
		observation.ServingAbsent &&
		observation.PrivateOnly &&
		backupruntime.ValidBackupRuntimeInstant(observation.ObservedAt) &&
		backupruntime.ValidBackupRuntimeInstant(at) &&
		!observation.ObservedAt.Before(grant.AdmittedAt) &&
		!observation.ObservedAt.After(at) &&
		(observation.Recovery != (change.PostgresReplicationWriterIsolationRecovery{}) ||
			at.Sub(observation.ObservedAt) <= postgresReplicationWriterFencePreflightAge)
}
