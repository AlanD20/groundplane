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

const postgresReplicationStorageTransferObservationKind = "backing-change-postgres-replication-storage-transfer-observation"

type storedPostgresReplicationStorageTransferObservation struct {
	Attempt     AttemptRef                                           `json:"attempt"`
	Observation change.PostgresReplicationStorageTransferObservation `json:"observation"`
	RecordedAt  time.Time                                            `json:"recorded_at"`
	Recovery    *storedPostgresReplicationEffectRecovery             `json:"recovery,omitempty"`
}

type PreparedPostgresReplicationStorageTransferObservation struct {
	Change         workqueue.Change
	Grant          change.PostgresReplicationStorageTransferGrant
	Observation    change.PostgresReplicationStorageTransferObservation
	Evidence       workexecution.Input
	RecordedAt     time.Time
	ReplayRevision int64
}

func postgresReplicationStorageTransferObservationKey(workID string) string {
	return StateKey(workID) + "/postgres-replication-storage-transfer-observation"
}

// PreparePostgresReplicationStorageTransferObservation records exact inode
// custody at the reviewed destination. EnableCandidate remains pending.
func (repository *Repository) PreparePostgresReplicationStorageTransferObservation(
	ctx context.Context,
	ref AttemptRef,
	revision, enableRevision, promotionRevision, shutdownRevision int64,
	request *change.PostgresReplicationStorageTransferObservation,
	at time.Time,
) (PreparedPostgresReplicationStorageTransferObservation, error) {
	var zero PreparedPostgresReplicationStorageTransferObservation
	admission, err := repository.PreparePostgresReplicationStorageTransfer(
		ctx,
		ref,
		revision,
		enableRevision,
		promotionRevision,
		shutdownRevision,
		false,
		at,
	)
	if err != nil {
		return zero, err
	}
	if admission.ReplayRevision == 0 {
		return zero, invalidPostgresReplicationStorageTransfer()
	}
	key := postgresReplicationStorageTransferObservationKey(ref.WorkID)
	rows, err := repository.readExact(ctx, revision, key)
	if err != nil {
		return zero, err
	}
	defer keyvalue.ClearValues(rows)
	row := rows[0]
	result := PreparedPostgresReplicationStorageTransferObservation{Change: admission.Change, Grant: admission.Grant}
	var saved storedPostgresReplicationStorageTransferObservation
	switch {
	case row == nil && request == nil:
		return result, nil
	case row == nil:
		saved = storedPostgresReplicationStorageTransferObservation{Attempt: ref, Observation: *request, RecordedAt: at}
	default:
		saved, err = decode[storedPostgresReplicationStorageTransferObservation](
			postgresReplicationStorageTransferObservationKind,
			row,
			key,
			revision,
		)
		if err != nil || row.Version != 1 || row.ModRevision <= admission.ReplayRevision || saved.Attempt != ref ||
			request != nil && *request != saved.Observation {
			return zero, invalidPostgresReplicationStorageTransfer()
		}
		result.ReplayRevision = row.ModRevision
	}
	if !backupruntime.ValidBackupRuntimeInstant(saved.RecordedAt) || saved.RecordedAt.After(at) ||
		saved.Observation.ObservedAt.After(
			saved.RecordedAt,
		) || saved.RecordedAt.Sub(saved.Observation.ObservedAt) > postgresReplicationWriterFencePreflightAge {
		return zero, invalidPostgresReplicationStorageTransfer()
	}
	result.Evidence, err = saved.Observation.Reference(admission.Grant)
	if err != nil {
		return zero, err
	}
	result.Observation, result.RecordedAt = saved.Observation, saved.RecordedAt
	if row == nil {
		if len(result.Change.Conditions)+1 > keyvalue.MaximumOperations {
			return zero, invalidPostgresReplicationStorageTransfer()
		}
		raw, err := encode(postgresReplicationStorageTransferObservationKind, saved)
		if err != nil {
			return zero, err
		}
		result.Change.Mutations = []keyvalue.Mutation{{Type: keyvalue.MutationPut, Key: key, Value: raw}}
	}
	return result, nil
}
