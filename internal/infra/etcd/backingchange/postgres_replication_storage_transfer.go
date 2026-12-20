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

const postgresReplicationStorageTransferKind = "backing-change-postgres-replication-storage-transfer"

type storedPostgresReplicationStorageTransfer struct {
	Attempt          AttemptRef                               `json:"attempt"`
	ShutdownRevision int64                                    `json:"shutdown_revision"`
	ShutdownEvidence workexecution.Input                      `json:"shutdown_evidence"`
	AdmittedAt       time.Time                                `json:"admitted_at"`
	ExpiresAt        time.Time                                `json:"expires_at"`
	Recovery         *storedPostgresReplicationEffectRecovery `json:"recovery,omitempty"`
}

type PreparedPostgresReplicationStorageTransfer struct {
	Change         workqueue.Change
	Grant          change.PostgresReplicationStorageTransferGrant
	ReplayRevision int64
}

func postgresReplicationStorageTransferKey(workID string) string {
	return StateKey(workID) + "/postgres-replication-storage-transfer"
}

// PreparePostgresReplicationStorageTransfer admits one transfer of the stopped
// standby data into the reviewed candidate Volume. A committed grant reopens read-only.
func (repository *Repository) PreparePostgresReplicationStorageTransfer(
	ctx context.Context,
	ref AttemptRef,
	revision, enableRevision, promotionRevision, shutdownRevision int64,
	admit bool,
	at time.Time,
) (PreparedPostgresReplicationStorageTransfer, error) {
	var zero PreparedPostgresReplicationStorageTransfer
	shutdown, err := repository.PreparePostgresReplicationPrivateShutdownObservation(
		ctx,
		ref,
		revision,
		enableRevision,
		promotionRevision,
		nil,
		at,
	)
	if err != nil {
		return zero, err
	}
	if shutdownRevision <= promotionRevision || shutdown.ReplayRevision != shutdownRevision ||
		shutdown.Evidence.Validate() != nil || len(shutdown.Change.Mutations) != 0 || !backupruntime.ValidBackupRuntimeInstant(at) ||
		at.Before(shutdown.RecordedAt) {
		return zero, invalidPostgresReplicationStorageTransfer()
	}
	loaded, err := repository.load(ctx, ref, revision)
	if err != nil {
		return zero, err
	}
	deadline := postgresReplicationWriterFenceDeadline(loaded)
	key := postgresReplicationStorageTransferKey(ref.WorkID)
	observationKey := postgresReplicationStorageTransferObservationKey(ref.WorkID)
	rows, err := repository.readExact(ctx, revision, key, observationKey)
	if err != nil {
		return zero, err
	}
	defer keyvalue.ClearValues(rows)
	row := rows[0]
	if row == nil && rows[1] != nil {
		return zero, invalidPostgresReplicationStorageTransfer()
	}
	guards, err := postgresReplicationStandbyGuards(shutdown.Change.Conditions, key, row)
	if err != nil {
		return zero, err
	}
	guards, err = postgresReplicationStandbyGuards(guards, observationKey, rows[1])
	if err != nil {
		return zero, err
	}
	result := PreparedPostgresReplicationStorageTransfer{Change: workqueue.Change{Conditions: guards}}
	expiry := func(admitted time.Time) time.Time {
		expires := admitted.Add(change.PostgresReplicationStorageTransferWindow)
		if deadline.Before(expires) {
			return deadline
		}
		return expires
	}
	saved := storedPostgresReplicationStorageTransfer{
		Attempt:          ref,
		ShutdownRevision: shutdownRevision,
		ShutdownEvidence: shutdown.Evidence,
		AdmittedAt:       at,
		ExpiresAt:        expiry(at),
	}
	if row != nil {
		saved, err = decode[storedPostgresReplicationStorageTransfer](
			postgresReplicationStorageTransferKind,
			row,
			key,
			revision,
		)
		if err != nil || row.Version != 1 || row.ModRevision <= shutdownRevision || saved.Attempt != ref ||
			saved.ShutdownRevision != shutdownRevision || saved.ShutdownEvidence != shutdown.Evidence ||
			saved.AdmittedAt.Before(
				shutdown.RecordedAt,
			) || saved.AdmittedAt.After(at) || !saved.ExpiresAt.Equal(expiry(saved.AdmittedAt)) {
			return zero, invalidPostgresReplicationStorageTransfer()
		}
		result.ReplayRevision = row.ModRevision
	}
	result.Grant = change.PostgresReplicationStorageTransferGrant{
		ShutdownGrant:    shutdown.Grant,
		Shutdown:         shutdown.Observation,
		ShutdownRevision: shutdownRevision,
		Revision:         result.ReplayRevision,
		AdmittedAt:       saved.AdmittedAt,
		ExpiresAt:        saved.ExpiresAt,
		Replay:           row != nil,
	}
	if row != nil {
		if result.Grant.Validate() != nil {
			return zero, invalidPostgresReplicationStorageTransfer()
		}
		return result, nil
	}
	if !admit {
		result.Grant = change.PostgresReplicationStorageTransferGrant{}
		return result, nil
	}
	if !saved.ExpiresAt.After(at) || len(guards)+1 > keyvalue.MaximumOperations {
		return zero, invalidPostgresReplicationStorageTransfer()
	}
	raw, err := encode(postgresReplicationStorageTransferKind, saved)
	if err != nil {
		return zero, err
	}
	result.Change.Mutations = []keyvalue.Mutation{{Type: keyvalue.MutationPut, Key: key, Value: raw}}
	return result, nil
}

func invalidPostgresReplicationStorageTransfer() error {
	return conflict(
		"PostgreSQL storage transfer requires exact committed private shutdown and pending EnableCandidate authority",
	)
}
