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

const postgresReplicationPrivatePromotionObservationKind = "backing-change-postgres-replication-private-promotion-observation"

type storedPostgresReplicationPrivatePromotionObservation struct {
	Attempt     AttemptRef                                            `json:"attempt"`
	Observation change.PostgresReplicationPrivatePromotionObservation `json:"observation"`
	RecordedAt  time.Time                                             `json:"recorded_at"`
	Recovery    *storedPostgresReplicationEffectRecovery              `json:"recovery,omitempty"`
}

type PreparedPostgresReplicationPrivatePromotionObservation struct {
	Change         workqueue.Change
	Observation    change.PostgresReplicationPrivatePromotionObservation
	Evidence       workexecution.Input
	RecordedAt     time.Time
	ReplayRevision int64
}

func postgresReplicationPrivatePromotionObservationKey(workID string) string {
	return StateKey(workID) + "/postgres-replication-private-promotion-observation"
}

// PreparePostgresReplicationPrivatePromotionObservation retains a proof of
// private promotion. Even after commit, EnableCandidate stays pending because
// serving runtime and Volume custody need their own proof.
func (repository *Repository) PreparePostgresReplicationPrivatePromotionObservation(
	ctx context.Context,
	ref AttemptRef,
	revision, enableRevision int64,
	request *change.PostgresReplicationPrivatePromotionObservation,
	at time.Time,
) (PreparedPostgresReplicationPrivatePromotionObservation, error) {
	var zero PreparedPostgresReplicationPrivatePromotionObservation
	admission, err := repository.PreparePostgresReplicationPrivatePromotion(ctx, ref, revision, enableRevision, nil, at)
	if err != nil {
		return zero, err
	}
	if admission.ReplayRevision == 0 {
		return zero, invalidPostgresReplicationPrivatePromotion()
	}
	key := postgresReplicationPrivatePromotionObservationKey(ref.WorkID)
	rows, err := repository.readExact(ctx, revision, key)
	if err != nil {
		return zero, err
	}
	defer keyvalue.ClearValues(rows)
	row := rows[0]
	result := PreparedPostgresReplicationPrivatePromotionObservation{Change: admission.Change}
	var saved storedPostgresReplicationPrivatePromotionObservation
	switch {
	case row == nil && request == nil:
		return result, nil
	case row == nil:
		saved = storedPostgresReplicationPrivatePromotionObservation{
			Attempt:     ref,
			Observation: *request,
			RecordedAt:  at,
		}
	default:
		saved, err = decode[storedPostgresReplicationPrivatePromotionObservation](
			postgresReplicationPrivatePromotionObservationKind,
			row,
			key,
			revision,
		)
		if err != nil || row.Version != 1 || row.ModRevision <= admission.ReplayRevision || saved.Attempt != ref ||
			request != nil && *request != saved.Observation {
			return zero, invalidPostgresReplicationPrivatePromotion()
		}
		result.ReplayRevision = row.ModRevision
	}
	if saved.Observation.Validate(admission.Grant) != nil ||
		!backupruntime.ValidBackupRuntimeInstant(saved.RecordedAt) ||
		saved.RecordedAt.After(at) ||
		saved.Observation.ObservedAt.After(saved.RecordedAt) ||
		saved.RecordedAt.Sub(saved.Observation.ObservedAt) > postgresReplicationWriterFencePreflightAge {
		return zero, invalidPostgresReplicationPrivatePromotion()
	}
	result.Evidence, err = saved.Observation.Reference()
	if err != nil {
		return zero, err
	}
	result.Observation, result.RecordedAt = saved.Observation, saved.RecordedAt
	if row == nil {
		if len(result.Change.Conditions)+1 > keyvalue.MaximumOperations {
			return zero, invalidPostgresReplicationPrivatePromotion()
		}
		raw, err := encode(postgresReplicationPrivatePromotionObservationKind, saved)
		if err != nil {
			return zero, err
		}
		result.Change.Mutations = []keyvalue.Mutation{{Type: keyvalue.MutationPut, Key: key, Value: raw}}
	}
	return result, nil
}
