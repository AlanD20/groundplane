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

const postgresReplicationPrivateShutdownKind = "backing-change-postgres-replication-private-shutdown"

type storedPostgresReplicationPrivateShutdown struct {
	Attempt           AttemptRef                               `json:"attempt"`
	PromotionRevision int64                                    `json:"promotion_revision"`
	PromotionEvidence workexecution.Input                      `json:"promotion_evidence"`
	AdmittedAt        time.Time                                `json:"admitted_at"`
	ExpiresAt         time.Time                                `json:"expires_at"`
	Recovery          *storedPostgresReplicationEffectRecovery `json:"recovery,omitempty"`
}

type PreparedPostgresReplicationPrivateShutdown struct {
	Change         workqueue.Change
	Grant          change.PostgresReplicationPrivateShutdownGrant
	ReplayRevision int64
}

func postgresReplicationPrivateShutdownKey(workID string) string {
	return StateKey(workID) + "/postgres-replication-private-shutdown"
}

// PreparePostgresReplicationPrivateShutdown admits one shutdown of the
// already-promoted private standby. A committed grant reopens read-only.
func (repository *Repository) PreparePostgresReplicationPrivateShutdown(
	ctx context.Context,
	ref AttemptRef,
	revision, enableRevision, promotionRevision int64,
	admit bool,
	at time.Time,
) (PreparedPostgresReplicationPrivateShutdown, error) {
	var zero PreparedPostgresReplicationPrivateShutdown
	promotion, err := repository.PreparePostgresReplicationPrivatePromotionObservation(
		ctx,
		ref,
		revision,
		enableRevision,
		nil,
		at,
	)
	if err != nil {
		return zero, err
	}
	if promotionRevision <= enableRevision || promotion.ReplayRevision != promotionRevision ||
		promotion.Evidence.Validate() != nil || len(promotion.Change.Mutations) != 0 || !backupruntime.ValidBackupRuntimeInstant(at) ||
		at.Before(promotion.RecordedAt) {
		return zero, invalidPostgresReplicationPrivateShutdown()
	}
	loaded, err := repository.load(ctx, ref, revision)
	if err != nil {
		return zero, err
	}
	deadline := postgresReplicationWriterFenceDeadline(loaded)
	key := postgresReplicationPrivateShutdownKey(ref.WorkID)
	observationKey := postgresReplicationPrivateShutdownObservationKey(ref.WorkID)
	rows, err := repository.readExact(ctx, revision, key, observationKey)
	if err != nil {
		return zero, err
	}
	defer keyvalue.ClearValues(rows)
	row := rows[0]
	if row == nil && rows[1] != nil {
		return zero, invalidPostgresReplicationPrivateShutdown()
	}
	guards, err := postgresReplicationStandbyGuards(promotion.Change.Conditions, key, row)
	if err != nil {
		return zero, err
	}
	guards, err = postgresReplicationStandbyGuards(guards, observationKey, rows[1])
	if err != nil {
		return zero, err
	}
	result := PreparedPostgresReplicationPrivateShutdown{Change: workqueue.Change{Conditions: guards}}
	expiry := func(admitted time.Time) time.Time {
		expires := admitted.Add(change.PostgresReplicationPrivateShutdownWindow)
		if deadline.Before(expires) {
			return deadline
		}
		return expires
	}
	saved := storedPostgresReplicationPrivateShutdown{
		Attempt:           ref,
		PromotionRevision: promotionRevision,
		PromotionEvidence: promotion.Evidence,
		AdmittedAt:        at,
		ExpiresAt:         expiry(at),
	}
	if row != nil {
		saved, err = decode[storedPostgresReplicationPrivateShutdown](
			postgresReplicationPrivateShutdownKind,
			row,
			key,
			revision,
		)
		if err != nil || row.Version != 1 || row.ModRevision <= promotionRevision || saved.Attempt != ref ||
			saved.PromotionRevision != promotionRevision || saved.PromotionEvidence != promotion.Evidence ||
			saved.AdmittedAt.Before(
				promotion.RecordedAt,
			) || saved.AdmittedAt.After(at) || !saved.ExpiresAt.Equal(expiry(saved.AdmittedAt)) {
			return zero, invalidPostgresReplicationPrivateShutdown()
		}
		result.ReplayRevision = row.ModRevision
	}
	result.Grant = change.PostgresReplicationPrivateShutdownGrant{
		Promotion: promotion.Observation, PromotionRevision: promotionRevision, Revision: result.ReplayRevision,
		AdmittedAt: saved.AdmittedAt, ExpiresAt: saved.ExpiresAt, Replay: row != nil,
	}
	if row != nil {
		if result.Grant.Validate() != nil {
			return zero, invalidPostgresReplicationPrivateShutdown()
		}
		return result, nil
	}
	if !admit {
		result.Grant = change.PostgresReplicationPrivateShutdownGrant{}
		return result, nil
	}
	if !saved.ExpiresAt.After(at) || len(guards)+1 > keyvalue.MaximumOperations {
		return zero, invalidPostgresReplicationPrivateShutdown()
	}
	raw, err := encode(postgresReplicationPrivateShutdownKind, saved)
	if err != nil {
		return zero, err
	}
	result.Change.Mutations = []keyvalue.Mutation{{Type: keyvalue.MutationPut, Key: key, Value: raw}}
	return result, nil
}

func invalidPostgresReplicationPrivateShutdown() error {
	return conflict(
		"PostgreSQL private shutdown requires exact committed promotion and pending EnableCandidate authority",
	)
}
