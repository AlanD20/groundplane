package backingchange

import (
	"context"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/infra/etcd/backupruntime"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

const postgresReplicationPrivatePromotionKind = "backing-change-postgres-replication-private-promotion"

type storedPostgresReplicationPrivatePromotion struct {
	Attempt    AttemptRef                                          `json:"attempt"`
	Preflight  change.PostgresReplicationPrivatePromotionPreflight `json:"preflight"`
	AdmittedAt time.Time                                           `json:"admitted_at"`
	ExpiresAt  time.Time                                           `json:"expires_at"`
	Recovery   *storedPostgresReplicationEffectRecovery            `json:"recovery,omitempty"`
}

type PreparedPostgresReplicationPrivatePromotion struct {
	Change         workqueue.Change
	Intent         change.PostgresReplicationPrivatePromotionIntent
	Isolation      change.PostgresReplicationWriterFenceObservation
	Grant          change.PostgresReplicationPrivatePromotionGrant
	ReplayRevision int64
}

func postgresReplicationPrivatePromotionKey(workID string) string {
	return StateKey(workID) + "/postgres-replication-private-promotion"
}

// PreparePostgresReplicationPrivatePromotion admits one promotion of the exact
// private standby. A nil request looks up authority without dispatching
// anything. A replay may only observe the confined candidate.
func (repository *Repository) PreparePostgresReplicationPrivatePromotion(
	ctx context.Context,
	ref AttemptRef,
	revision, enableRevision int64,
	request *change.PostgresReplicationPrivatePromotionPreflight,
	at time.Time,
) (PreparedPostgresReplicationPrivatePromotion, error) {
	var zero PreparedPostgresReplicationPrivatePromotion
	loaded, err := repository.load(ctx, ref, revision)
	if err != nil {
		return zero, err
	}
	cutover, checkpoint := loaded.state.Cutover, loaded.view.Checkpoint.Record
	if loaded.state.Plan.Operation != change.ChangeRuntime || len(cutover.Receipts) != 3 ||
		cutover.Pending == nil || cutover.Pending.Step != change.EnableCandidate || loaded.stateRevision != enableRevision ||
		checkpoint == nil || checkpoint.Sequence != 7 || !backupruntime.ValidBackupRuntimeInstant(at) || at.Before(checkpoint.RecordedAt) {
		return zero, invalidPostgresReplicationPrivatePromotion()
	}
	parent, err := repository.PrepareGrant(ctx, ref, revision, 4, at)
	if err != nil {
		return zero, err
	}
	if parent.ReplayRevision != enableRevision || parent.Effect != *cutover.Pending ||
		len(parent.Change.Mutations) != 0 {
		keyvalue.ClearMutationValues(parent.Change.Mutations)
		return zero, invalidPostgresReplicationPrivatePromotion()
	}
	key := postgresReplicationPrivatePromotionKey(ref.WorkID)
	keys := []string{
		GrantKey(ref.WorkID, 2),
		GrantKey(ref.WorkID, 3),
		GrantKey(ref.WorkID, 4),
		ReceiptKey(ref.WorkID, 4),
		postgresReplicationCutoffKey(ref.WorkID),
		key,
		postgresReplicationPrivatePromotionObservationKey(ref.WorkID),
	}
	rows, err := repository.readExact(ctx, revision, keys...)
	if err != nil {
		return zero, err
	}
	defer keyvalue.ClearValues(rows)
	if rows[0] == nil || rows[1] == nil || rows[2] == nil || rows[0].Version != 1 || rows[1].Version != 1 ||
		rows[2].Version != 1 || rows[2].ModRevision != enableRevision || rows[3] != nil || rows[4] == nil ||
		rows[5] == nil && rows[6] != nil {
		return zero, invalidPostgresReplicationPrivatePromotion()
	}
	fenceRevision, replayGrantRevision := rows[0].ModRevision, rows[1].ModRevision
	replay, err := repository.PreparePostgresReplicationReplay(
		ctx,
		ref,
		revision,
		fenceRevision,
		replayGrantRevision,
		nil,
		at,
	)
	if err != nil {
		return zero, err
	}
	if replay.ReplayRevision <= replayGrantRevision || len(replay.Change.Mutations) != 0 ||
		replay.Evidence != cutover.Receipts[2].Proof {
		keyvalue.ClearMutationValues(replay.Change.Mutations)
		return zero, invalidPostgresReplicationPrivatePromotion()
	}
	fence, err := repository.readHistoricalPostgresReplicationWriterFenceObservation(
		ctx,
		ref,
		loaded,
		fenceRevision,
		at,
	)
	if err != nil {
		return zero, err
	}
	cutoff, err := openPostgresReplicationCutoff(ref, revision, fenceRevision, rows[4], nil, at)
	if err != nil {
		return zero, err
	}
	defer clear(cutoff.Report.Cutoff)
	fenceReceipt := cutover.Receipts[1]
	source, err := change.OpenPostgresReplicationCutoff(loaded.state.Plan, fenceReceipt.Effect, fence.Evidence,
		fenceReceipt.FinalCommit, cutoff.Report.Cutoff, fence.Standby.SourceFloor)
	if err != nil {
		return zero, err
	}
	intent := change.PostgresReplicationPrivatePromotionIntent{
		Effect:            parent.Effect,
		EnableRevision:    enableRevision,
		Standby:           fence.Standby,
		CutoffRevision:    rows[4].ModRevision,
		ReplayRevision:    replay.ReplayRevision,
		CutoffEvidence:    fenceReceipt.FinalCommit,
		ReplayEvidence:    replay.Evidence,
		IsolationEvidence: fence.Evidence,
		Source:            source.Identity,
	}
	if err := intent.Validate(); err != nil {
		return zero, err
	}
	guards := make([]keyvalue.Condition, len(keys))
	for index, key := range keys {
		guards[index].Key = key
		if rows[index] != nil {
			guards[index].ModRevision = rows[index].ModRevision
		}
	}
	conditions, err := JoinPostgresCredentialReadConditions(
		parent.Change.Conditions,
		replay.Change.Conditions,
		fence.Change.Conditions,
		guards,
	)
	if err != nil {
		return zero, err
	}
	result := PreparedPostgresReplicationPrivatePromotion{
		Intent:    intent,
		Isolation: fence.Observation,
		Change:    workqueue.Change{Conditions: conditions},
	}
	row := rows[5]
	deadline := postgresReplicationWriterFenceDeadline(loaded)
	if row != nil {
		saved, err := decode[storedPostgresReplicationPrivatePromotion](
			postgresReplicationPrivatePromotionKind,
			row,
			key,
			revision,
		)
		if err != nil || row.Version != 1 || row.ModRevision <= enableRevision || saved.Attempt != ref ||
			!validPostgresReplicationPrivatePromotionPreflight(
				saved.Preflight,
				intent,
				checkpoint.RecordedAt,
				saved.AdmittedAt,
			) ||
			saved.AdmittedAt.After(
				at,
			) || !saved.ExpiresAt.Equal(postgresReplicationPrivatePromotionExpiry(saved.AdmittedAt, deadline)) ||
			!saved.ExpiresAt.After(saved.AdmittedAt) || request != nil && *request != saved.Preflight {
			return zero, invalidPostgresReplicationPrivatePromotion()
		}
		result.ReplayRevision = row.ModRevision
		result.Grant = change.PostgresReplicationPrivatePromotionGrant{
			Preflight:  saved.Preflight,
			Revision:   row.ModRevision,
			AdmittedAt: saved.AdmittedAt,
			ExpiresAt:  saved.ExpiresAt,
			Replay:     true,
		}
		return result, nil
	}
	if request == nil {
		return result, nil
	}
	expires := postgresReplicationPrivatePromotionExpiry(at, deadline)
	if !validPostgresReplicationPrivatePromotionPreflight(*request, intent, checkpoint.RecordedAt, at) ||
		!at.Before(expires) ||
		len(conditions)+1 > keyvalue.MaximumOperations {
		return zero, invalidPostgresReplicationPrivatePromotion()
	}
	raw, err := encode(postgresReplicationPrivatePromotionKind, storedPostgresReplicationPrivatePromotion{
		Attempt: ref, Preflight: *request, AdmittedAt: at, ExpiresAt: expires,
	})
	if err != nil {
		return zero, err
	}
	result.Grant = change.PostgresReplicationPrivatePromotionGrant{
		Preflight:  *request,
		AdmittedAt: at,
		ExpiresAt:  expires,
	}
	result.Change.Mutations = []keyvalue.Mutation{{Type: keyvalue.MutationPut, Key: key, Value: raw}}
	return result, nil
}

func validPostgresReplicationPrivatePromotionPreflight(preflight change.PostgresReplicationPrivatePromotionPreflight,
	intent change.PostgresReplicationPrivatePromotionIntent, checkpointAt, at time.Time,
) bool {
	return preflight.Intent == intent && preflight.Validate() == nil && backupruntime.ValidBackupRuntimeInstant(at) &&
		!preflight.ObservedAt.Before(checkpointAt) && !preflight.ObservedAt.After(at) &&
		at.Sub(preflight.ObservedAt) <= postgresReplicationWriterFencePreflightAge
}

func postgresReplicationPrivatePromotionExpiry(admittedAt, deadline time.Time) time.Time {
	expires := admittedAt.Add(change.PostgresReplicationPrivatePromotionWindow)
	if deadline.Before(expires) {
		return deadline
	}
	return expires
}

func invalidPostgresReplicationPrivatePromotion() error {
	return conflict(
		"PostgreSQL private promotion requires exact standby replay, writer isolation and pending EnableCandidate authority",
	)
}
