package backingchange

import (
	"context"
	"time"

	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/backupruntime"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

const postgresReplicationServingStartedKind = "backing-change-postgres-replication-serving-started"

type storedPostgresReplicationServingStarted struct {
	Attempt     AttemptRef                                      `json:"attempt"`
	Observation executionplan.PostgresReplicationServingStarted `json:"observation"`
	RecordedAt  time.Time                                       `json:"recorded_at"`
	Recovery    *storedPostgresReplicationEffectRecovery        `json:"recovery,omitempty"`
}

type PreparedPostgresReplicationServingStarted struct {
	Change         workqueue.Change
	Grant          executionplan.PostgresReplicationServingStartGrant
	Observation    executionplan.PostgresReplicationServingStarted
	Evidence       workexecution.Input
	RecordedAt     time.Time
	ReplayRevision int64
}

func postgresReplicationServingStartedKey(workID string) string {
	return StateKey(workID) + "/postgres-replication-serving-started"
}

// PreparePostgresReplicationServingStarted records the exact running process
// and its PostgreSQL lineage. EnableCandidate remains pending.
func (repository *Repository) PreparePostgresReplicationServingStarted(
	ctx context.Context,
	ref AttemptRef,
	revision, enableRevision, promotionRevision, shutdownRevision, storageRevision, createdRevision int64,
	request *executionplan.PostgresReplicationServingStarted,
	at time.Time,
) (PreparedPostgresReplicationServingStarted, error) {
	var zero PreparedPostgresReplicationServingStarted
	admission, err := repository.PreparePostgresReplicationServingStart(
		ctx,
		ref,
		revision,
		enableRevision,
		promotionRevision,
		shutdownRevision,
		storageRevision,
		createdRevision,
		false,
		at,
	)
	if err != nil {
		return zero, err
	}
	if admission.ReplayRevision == 0 {
		return zero, invalidPostgresReplicationServingStart()
	}
	key := postgresReplicationServingStartedKey(ref.WorkID)
	rows, err := repository.readExact(ctx, revision, key)
	if err != nil {
		return zero, err
	}
	defer keyvalue.ClearValues(rows)
	row := rows[0]
	result := PreparedPostgresReplicationServingStarted{Change: admission.Change, Grant: admission.Grant}
	var saved storedPostgresReplicationServingStarted
	switch {
	case row == nil && request == nil:
		return result, nil
	case row == nil:
		saved = storedPostgresReplicationServingStarted{Attempt: ref, Observation: *request, RecordedAt: at}
	default:
		saved, err = decode[storedPostgresReplicationServingStarted](
			postgresReplicationServingStartedKind,
			row,
			key,
			revision,
		)
		if err != nil || row.Version != 1 || row.ModRevision <= admission.ReplayRevision || saved.Attempt != ref ||
			request != nil && *request != saved.Observation {
			return zero, invalidPostgresReplicationServingStart()
		}
		result.ReplayRevision = row.ModRevision
	}
	if saved.Observation.Network != admission.servingNetwork ||
		saved.Observation.NetworkID != admission.serving.NetworkID ||
		saved.Observation.EndpointID == admission.serving.EndpointID ||
		!backupruntime.ValidBackupRuntimeInstant(saved.RecordedAt) ||
		saved.RecordedAt.After(at) ||
		saved.Observation.ObservedAt.After(saved.RecordedAt) ||
		saved.RecordedAt.Sub(saved.Observation.ObservedAt) > postgresReplicationWriterFencePreflightAge {
		return zero, invalidPostgresReplicationServingStart()
	}
	result.Evidence, err = saved.Observation.Reference(admission.Grant, admission.shutdown)
	if err != nil {
		return zero, err
	}
	result.Observation, result.RecordedAt = saved.Observation, saved.RecordedAt
	if row == nil {
		if len(result.Change.Conditions)+1 > keyvalue.MaximumOperations {
			return zero, invalidPostgresReplicationServingStart()
		}
		raw, err := encode(postgresReplicationServingStartedKind, saved)
		if err != nil {
			return zero, err
		}
		result.Change.Mutations = []keyvalue.Mutation{{Type: keyvalue.MutationPut, Key: key, Value: raw}}
	}
	return result, nil
}
