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

const postgresReplicationServingCreateKind = "backing-change-postgres-replication-serving-create"

type storedPostgresReplicationServingCreate struct {
	Attempt         AttemptRef                               `json:"attempt"`
	StorageRevision int64                                    `json:"storage_revision"`
	StorageEvidence workexecution.Input                      `json:"storage_evidence"`
	AdmittedAt      time.Time                                `json:"admitted_at"`
	ExpiresAt       time.Time                                `json:"expires_at"`
	Recovery        *storedPostgresReplicationEffectRecovery `json:"recovery,omitempty"`
}

type PreparedPostgresReplicationServingCreate struct {
	Change         workqueue.Change
	Grant          executionplan.PostgresReplicationServingCreateGrant
	ReplayRevision int64
	transferred    change.PostgresReplicationStorageTransferObservation
	private        change.PostgresReplicationVerifiedStandby
	shutdown       change.PostgresReplicationPrivateShutdownObservation
}

func postgresReplicationServingCreateKey(workID string) string {
	return StateKey(workID) + "/postgres-replication-serving-create"
}

// PreparePostgresReplicationServingCreate admits one dormant container creation
// for the exact adopted Volume. A committed grant reopens read-only.
func (repository *Repository) PreparePostgresReplicationServingCreate(
	ctx context.Context,
	ref AttemptRef,
	revision, enableRevision, promotionRevision, shutdownRevision, storageRevision int64,
	admit bool,
	at time.Time,
) (PreparedPostgresReplicationServingCreate, error) {
	var zero PreparedPostgresReplicationServingCreate
	storage, err := repository.PreparePostgresReplicationStorageTransferObservation(
		ctx,
		ref,
		revision,
		enableRevision,
		promotionRevision,
		shutdownRevision,
		nil,
		at,
	)
	if err != nil {
		return zero, err
	}
	if storageRevision <= shutdownRevision || storage.ReplayRevision != storageRevision ||
		storage.Evidence.Validate() != nil || len(storage.Change.Mutations) != 0 || !backupruntime.ValidBackupRuntimeInstant(at) ||
		at.Before(storage.RecordedAt) {
		return zero, invalidPostgresReplicationServingCreate()
	}
	loaded, err := repository.load(ctx, ref, revision)
	if err != nil {
		return zero, err
	}
	deadline := postgresReplicationWriterFenceDeadline(loaded)
	key := postgresReplicationServingCreateKey(ref.WorkID)
	observationKey := postgresReplicationServingCreatedKey(ref.WorkID)
	rows, err := repository.readExact(ctx, revision, key, observationKey)
	if err != nil {
		return zero, err
	}
	defer keyvalue.ClearValues(rows)
	row := rows[0]
	if row == nil && rows[1] != nil {
		return zero, invalidPostgresReplicationServingCreate()
	}
	guards, err := postgresReplicationStandbyGuards(storage.Change.Conditions, key, row)
	if err != nil {
		return zero, err
	}
	guards, err = postgresReplicationStandbyGuards(guards, observationKey, rows[1])
	if err != nil {
		return zero, err
	}
	result := PreparedPostgresReplicationServingCreate{
		Change:      workqueue.Change{Conditions: guards},
		transferred: storage.Observation,
		private:     storage.Grant.ShutdownGrant.Promotion.Intent.Standby,
		shutdown:    storage.Grant.Shutdown,
	}
	expiry := func(admitted time.Time) time.Time {
		expires := admitted.Add(executionplan.PostgresReplicationServingCreateWindow)
		if deadline.Before(expires) {
			return deadline
		}
		return expires
	}
	saved := storedPostgresReplicationServingCreate{
		Attempt:         ref,
		StorageRevision: storageRevision,
		StorageEvidence: storage.Evidence,
		AdmittedAt:      at,
		ExpiresAt:       expiry(at),
	}
	if row != nil {
		saved, err = decode[storedPostgresReplicationServingCreate](
			postgresReplicationServingCreateKind,
			row,
			key,
			revision,
		)
		if err != nil || row.Version != 1 || row.ModRevision <= storageRevision || saved.Attempt != ref ||
			saved.StorageRevision != storageRevision || saved.StorageEvidence != storage.Evidence ||
			saved.AdmittedAt.Before(
				storage.RecordedAt,
			) || saved.AdmittedAt.After(at) || !saved.ExpiresAt.Equal(expiry(saved.AdmittedAt)) {
			return zero, invalidPostgresReplicationServingCreate()
		}
		result.ReplayRevision = row.ModRevision
	}
	result.Grant = executionplan.PostgresReplicationServingCreateGrant{
		Effect: storage.Grant.ShutdownGrant.Promotion.Intent.Effect, StorageEvidence: storage.Evidence,
		StorageRevision: storageRevision, Revision: result.ReplayRevision,
		AdmittedAt: saved.AdmittedAt, ExpiresAt: saved.ExpiresAt, Replay: row != nil,
	}
	if row != nil {
		if result.Grant.Validate() != nil {
			return zero, invalidPostgresReplicationServingCreate()
		}
		return result, nil
	}
	if !admit {
		result.Grant = executionplan.PostgresReplicationServingCreateGrant{}
		return result, nil
	}
	if !saved.ExpiresAt.After(at) || len(guards)+1 > keyvalue.MaximumOperations {
		return zero, invalidPostgresReplicationServingCreate()
	}
	raw, err := encode(postgresReplicationServingCreateKind, saved)
	if err != nil {
		return zero, err
	}
	result.Change.Mutations = []keyvalue.Mutation{{Type: keyvalue.MutationPut, Key: key, Value: raw}}
	return result, nil
}

func invalidPostgresReplicationServingCreate() error {
	return conflict(
		"PostgreSQL serving creation requires exact committed storage transfer and pending EnableCandidate authority",
	)
}
