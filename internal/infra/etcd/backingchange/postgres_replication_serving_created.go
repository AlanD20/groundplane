package backingchange

import (
	"context"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/backupruntime"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

const postgresReplicationServingCreatedKind = "backing-change-postgres-replication-serving-created"

type storedPostgresReplicationServingCreated struct {
	Attempt     AttemptRef                                      `json:"attempt"`
	Observation executionplan.PostgresReplicationServingCreated `json:"observation"`
	RecordedAt  time.Time                                       `json:"recorded_at"`
	Recovery    *storedPostgresReplicationEffectRecovery        `json:"recovery,omitempty"`
}

type PreparedPostgresReplicationServingCreated struct {
	Change         workqueue.Change
	Grant          executionplan.PostgresReplicationServingCreateGrant
	Observation    executionplan.PostgresReplicationServingCreated
	Evidence       workexecution.Input
	RecordedAt     time.Time
	ReplayRevision int64
	shutdown       change.PostgresReplicationPrivateShutdownObservation
}

func postgresReplicationServingCreatedKey(workID string) string {
	return StateKey(workID) + "/postgres-replication-serving-created"
}

// PreparePostgresReplicationServingCreated records the dormant serving
// container against the adopted inode. EnableCandidate remains pending.
func (repository *Repository) PreparePostgresReplicationServingCreated(
	ctx context.Context,
	ref AttemptRef,
	revision, enableRevision, promotionRevision, shutdownRevision, storageRevision int64,
	request *executionplan.PostgresReplicationServingCreated,
	at time.Time,
) (PreparedPostgresReplicationServingCreated, error) {
	var zero PreparedPostgresReplicationServingCreated
	admission, err := repository.PreparePostgresReplicationServingCreate(
		ctx,
		ref,
		revision,
		enableRevision,
		promotionRevision,
		shutdownRevision,
		storageRevision,
		false,
		at,
	)
	if err != nil {
		return zero, err
	}
	if admission.ReplayRevision == 0 {
		return zero, invalidPostgresReplicationServingCreate()
	}
	key := postgresReplicationServingCreatedKey(ref.WorkID)
	rows, err := repository.readExact(ctx, revision, key)
	if err != nil {
		return zero, err
	}
	defer keyvalue.ClearValues(rows)
	row := rows[0]
	result := PreparedPostgresReplicationServingCreated{
		Change:   admission.Change,
		Grant:    admission.Grant,
		shutdown: admission.shutdown,
	}
	var saved storedPostgresReplicationServingCreated
	switch {
	case row == nil && request == nil:
		return result, nil
	case row == nil:
		saved = storedPostgresReplicationServingCreated{Attempt: ref, Observation: *request, RecordedAt: at}
	default:
		saved, err = decode[storedPostgresReplicationServingCreated](
			postgresReplicationServingCreatedKind,
			row,
			key,
			revision,
		)
		if err != nil || row.Version != 1 || row.ModRevision <= admission.ReplayRevision || saved.Attempt != ref ||
			request != nil && *request != saved.Observation {
			return zero, invalidPostgresReplicationServingCreate()
		}
		result.ReplayRevision = row.ModRevision
	}
	if !backupruntime.ValidBackupRuntimeInstant(saved.RecordedAt) || saved.RecordedAt.After(at) ||
		saved.Observation.ObservedAt.After(
			saved.RecordedAt,
		) || saved.RecordedAt.Sub(saved.Observation.ObservedAt) > postgresReplicationWriterFencePreflightAge {
		return zero, invalidPostgresReplicationServingCreate()
	}
	result.Evidence, err = saved.Observation.Reference(admission.Grant, admission.transferred, admission.private)
	if err != nil {
		return zero, err
	}
	result.Observation, result.RecordedAt = saved.Observation, saved.RecordedAt
	if row == nil {
		if len(result.Change.Conditions)+1 > keyvalue.MaximumOperations {
			return zero, invalidPostgresReplicationServingCreate()
		}
		raw, err := encode(postgresReplicationServingCreatedKind, saved)
		if err != nil {
			return zero, err
		}
		result.Change.Mutations = []keyvalue.Mutation{{Type: keyvalue.MutationPut, Key: key, Value: raw}}
	}
	return result, nil
}
