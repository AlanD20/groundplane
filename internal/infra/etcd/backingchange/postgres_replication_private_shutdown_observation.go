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

const postgresReplicationPrivateShutdownObservationKind = "backing-change-postgres-replication-private-shutdown-observation"

type storedPostgresReplicationPrivateShutdownObservation struct {
	Attempt     AttemptRef                                           `json:"attempt"`
	Observation change.PostgresReplicationPrivateShutdownObservation `json:"observation"`
	RecordedAt  time.Time                                            `json:"recorded_at"`
	Recovery    *storedPostgresReplicationEffectRecovery             `json:"recovery,omitempty"`
}

type PreparedPostgresReplicationPrivateShutdownObservation struct {
	Change         workqueue.Change
	Grant          change.PostgresReplicationPrivateShutdownGrant
	Observation    change.PostgresReplicationPrivateShutdownObservation
	Evidence       workexecution.Input
	RecordedAt     time.Time
	ReplayRevision int64
}

func postgresReplicationPrivateShutdownObservationKey(workID string) string {
	return StateKey(workID) + "/postgres-replication-private-shutdown-observation"
}

// PreparePostgresReplicationPrivateShutdownObservation records the clean exit
// and control-file checkpoint without changing native serving or storage state.
func (repository *Repository) PreparePostgresReplicationPrivateShutdownObservation(
	ctx context.Context,
	ref AttemptRef,
	revision, enableRevision, promotionRevision int64,
	request *change.PostgresReplicationPrivateShutdownObservation,
	at time.Time,
) (PreparedPostgresReplicationPrivateShutdownObservation, error) {
	var zero PreparedPostgresReplicationPrivateShutdownObservation
	admission, err := repository.PreparePostgresReplicationPrivateShutdown(
		ctx,
		ref,
		revision,
		enableRevision,
		promotionRevision,
		false,
		at,
	)
	if err != nil {
		return zero, err
	}
	if admission.ReplayRevision == 0 {
		return zero, invalidPostgresReplicationPrivateShutdown()
	}
	key := postgresReplicationPrivateShutdownObservationKey(ref.WorkID)
	rows, err := repository.readExact(ctx, revision, key)
	if err != nil {
		return zero, err
	}
	defer keyvalue.ClearValues(rows)
	row := rows[0]
	result := PreparedPostgresReplicationPrivateShutdownObservation{Change: admission.Change, Grant: admission.Grant}
	var saved storedPostgresReplicationPrivateShutdownObservation
	switch {
	case row == nil && request == nil:
		return result, nil
	case row == nil:
		saved = storedPostgresReplicationPrivateShutdownObservation{Attempt: ref, Observation: *request, RecordedAt: at}
	default:
		saved, err = decode[storedPostgresReplicationPrivateShutdownObservation](
			postgresReplicationPrivateShutdownObservationKind,
			row,
			key,
			revision,
		)
		if err != nil || row.Version != 1 || row.ModRevision <= admission.ReplayRevision || saved.Attempt != ref ||
			request != nil && *request != saved.Observation {
			return zero, invalidPostgresReplicationPrivateShutdown()
		}
		result.ReplayRevision = row.ModRevision
	}
	if !backupruntime.ValidBackupRuntimeInstant(saved.RecordedAt) || saved.RecordedAt.After(at) ||
		saved.Observation.ObservedAt.After(
			saved.RecordedAt,
		) || saved.RecordedAt.Sub(saved.Observation.ObservedAt) > postgresReplicationWriterFencePreflightAge {
		return zero, invalidPostgresReplicationPrivateShutdown()
	}
	result.Evidence, err = saved.Observation.Reference(admission.Grant)
	if err != nil {
		return zero, err
	}
	result.Observation, result.RecordedAt = saved.Observation, saved.RecordedAt
	if row == nil {
		if len(result.Change.Conditions)+1 > keyvalue.MaximumOperations {
			return zero, invalidPostgresReplicationPrivateShutdown()
		}
		raw, err := encode(postgresReplicationPrivateShutdownObservationKind, saved)
		if err != nil {
			return zero, err
		}
		result.Change.Mutations = []keyvalue.Mutation{{Type: keyvalue.MutationPut, Key: key, Value: raw}}
	}
	return result, nil
}
