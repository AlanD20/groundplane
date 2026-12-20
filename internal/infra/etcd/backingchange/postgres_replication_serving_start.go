package backingchange

import (
	"context"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/networkname"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/backupruntime"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

const postgresReplicationServingStartKind = "backing-change-postgres-replication-serving-start"

type storedPostgresReplicationServingStart struct {
	Attempt         AttemptRef                               `json:"attempt"`
	CreatedRevision int64                                    `json:"created_revision"`
	CreatedEvidence workexecution.Input                      `json:"created_evidence"`
	AdmittedAt      time.Time                                `json:"admitted_at"`
	ExpiresAt       time.Time                                `json:"expires_at"`
	Recovery        *storedPostgresReplicationEffectRecovery `json:"recovery,omitempty"`
}

type PreparedPostgresReplicationServingStart struct {
	Change         workqueue.Change
	Grant          executionplan.PostgresReplicationServingStartGrant
	ReplayRevision int64
	shutdown       change.PostgresReplicationPrivateShutdownObservation
	serving        change.PostgresReplicationEndpoint
	servingNetwork string
}

func postgresReplicationServingStartKey(workID string) string {
	return StateKey(workID) + "/postgres-replication-serving-start"
}

// PreparePostgresReplicationServingStart admits one Start of the verified
// dormant container. A committed grant reopens read-only.
func (repository *Repository) PreparePostgresReplicationServingStart(
	ctx context.Context,
	ref AttemptRef,
	revision, enableRevision, promotionRevision, shutdownRevision, storageRevision, createdRevision int64,
	admit bool,
	at time.Time,
) (PreparedPostgresReplicationServingStart, error) {
	var zero PreparedPostgresReplicationServingStart
	created, err := repository.PreparePostgresReplicationServingCreated(
		ctx,
		ref,
		revision,
		enableRevision,
		promotionRevision,
		shutdownRevision,
		storageRevision,
		nil,
		at,
	)
	if err != nil {
		return zero, err
	}
	if createdRevision <= storageRevision || created.ReplayRevision != createdRevision ||
		created.Evidence.Validate() != nil || len(created.Change.Mutations) != 0 || !backupruntime.ValidBackupRuntimeInstant(at) ||
		at.Before(created.RecordedAt) {
		return zero, invalidPostgresReplicationServingStart()
	}
	loaded, err := repository.load(ctx, ref, revision)
	if err != nil {
		return zero, err
	}
	deadline := postgresReplicationWriterFenceDeadline(loaded)
	key := postgresReplicationServingStartKey(ref.WorkID)
	observationKey := postgresReplicationServingStartedKey(ref.WorkID)
	fenceKey := postgresReplicationWriterFenceObservationKey(ref.WorkID)
	rows, err := repository.readExact(ctx, revision, key, observationKey, fenceKey)
	if err != nil {
		return zero, err
	}
	defer keyvalue.ClearValues(rows)
	row := rows[0]
	if row == nil && rows[1] != nil || len(loaded.state.Cutover.Receipts) != 3 {
		return zero, invalidPostgresReplicationServingStart()
	}
	fence, err := decode[storedPostgresReplicationWriterFenceObservation](
		postgresReplicationWriterFenceObservationKind,
		rows[2],
		fenceKey,
		revision,
	)
	if err != nil || rows[2].Version != 1 || fence.Attempt != ref {
		return zero, invalidPostgresReplicationServingStart()
	}
	isolation, err := fence.Observation.Reference()
	if err != nil || isolation != loaded.state.Cutover.Receipts[1].Proof {
		return zero, invalidPostgresReplicationServingStart()
	}
	serving := fence.Observation.Intent.Binding.Serving
	servingNetwork, err := networkname.New(serving.Network)
	if err != nil {
		return zero, err
	}
	guards, err := postgresReplicationStandbyGuards(created.Change.Conditions, key, row)
	if err != nil {
		return zero, err
	}
	guards, err = postgresReplicationStandbyGuards(guards, observationKey, rows[1])
	if err != nil {
		return zero, err
	}
	guards, err = postgresReplicationStandbyGuards(guards, fenceKey, rows[2])
	if err != nil {
		return zero, err
	}
	result := PreparedPostgresReplicationServingStart{Change: workqueue.Change{Conditions: guards},
		shutdown: created.shutdown, serving: serving, servingNetwork: servingNetwork}
	expiry := func(admitted time.Time) time.Time {
		expires := admitted.Add(executionplan.PostgresReplicationServingStartWindow)
		if deadline.Before(expires) {
			return deadline
		}
		return expires
	}
	saved := storedPostgresReplicationServingStart{
		Attempt: ref, CreatedRevision: createdRevision, CreatedEvidence: created.Evidence, AdmittedAt: at, ExpiresAt: expiry(at),
	}
	if row != nil {
		saved, err = decode[storedPostgresReplicationServingStart](
			postgresReplicationServingStartKind,
			row,
			key,
			revision,
		)
		if err != nil || row.Version != 1 || row.ModRevision <= createdRevision || saved.Attempt != ref ||
			saved.CreatedRevision != createdRevision || saved.CreatedEvidence != created.Evidence ||
			saved.AdmittedAt.Before(
				created.RecordedAt,
			) || saved.AdmittedAt.After(at) || !saved.ExpiresAt.Equal(expiry(saved.AdmittedAt)) {
			return zero, invalidPostgresReplicationServingStart()
		}
		result.ReplayRevision = row.ModRevision
	}
	result.Grant = executionplan.PostgresReplicationServingStartGrant{
		Effect: created.Grant.Effect, Created: created.Observation, CreatedEvidence: created.Evidence,
		CreatedRevision: createdRevision, Revision: result.ReplayRevision,
		AdmittedAt: saved.AdmittedAt, ExpiresAt: saved.ExpiresAt, Replay: row != nil,
	}
	if row != nil {
		if result.Grant.Validate() != nil {
			return zero, invalidPostgresReplicationServingStart()
		}
		return result, nil
	}
	if !admit {
		result.Grant = executionplan.PostgresReplicationServingStartGrant{}
		return result, nil
	}
	if !saved.ExpiresAt.After(at) || len(guards)+1 > keyvalue.MaximumOperations {
		return zero, invalidPostgresReplicationServingStart()
	}
	raw, err := encode(postgresReplicationServingStartKind, saved)
	if err != nil {
		return zero, err
	}
	result.Change.Mutations = []keyvalue.Mutation{{Type: keyvalue.MutationPut, Key: key, Value: raw}}
	return result, nil
}

func invalidPostgresReplicationServingStart() error {
	return conflict(
		"PostgreSQL serving Start requires the exact committed dormant runtime and pending EnableCandidate authority",
	)
}
