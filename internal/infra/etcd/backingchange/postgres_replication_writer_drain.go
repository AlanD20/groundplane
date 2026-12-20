package backingchange

import (
	"context"
	"slices"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/infra/etcd/backupruntime"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

const postgresReplicationWriterDrainKind = "backing-change-postgres-replication-writer-drain"

type storedPostgresReplicationWriterDrain struct {
	Attempt    AttemptRef                                     `json:"attempt"`
	Preflight  change.PostgresReplicationWriterDrainPreflight `json:"preflight"`
	AdmittedAt time.Time                                      `json:"admitted_at"`
	ExpiresAt  time.Time                                      `json:"expires_at"`
}

type PreparedPostgresReplicationWriterDrain struct {
	Change         workqueue.Change
	Grant          change.PostgresReplicationWriterDrainGrant
	ReplayRevision int64
}

type postgresReplicationWriterDrainScope struct {
	loaded snapshot
	fence  PreparedPostgresReplicationWriterFenceObservation
	intent change.PostgresReplicationWriterDrainIntent
}

func postgresReplicationWriterDrainKey(workID string) string {
	return StateKey(workID) + "/postgres-replication-writer-drain"
}

func (repository *Repository) loadPostgresReplicationWriterDrainScope(
	ctx context.Context,
	ref AttemptRef,
	revision, fenceRevision int64,
	at time.Time,
) (postgresReplicationWriterDrainScope, error) {
	var zero postgresReplicationWriterDrainScope
	fence, err := repository.ReadPostgresReplicationWriterFenceObservation(ctx, ref, revision, fenceRevision, at)
	if err != nil {
		return zero, err
	}
	loaded, err := repository.load(ctx, ref, revision)
	if err != nil {
		return zero, err
	}
	intent := change.PostgresReplicationWriterDrainIntent{Fence: fence.Observation.Intent,
		IsolationRevision: fence.ReplayRevision, IsolationEvidence: fence.Evidence}
	if intent.Validate(fence.Observation) != nil {
		return zero, invalidPostgresReplicationWriterFence()
	}
	return postgresReplicationWriterDrainScope{loaded: loaded, fence: fence, intent: intent}, nil
}

func (scope postgresReplicationWriterDrainScope) pending() bool {
	cutover := scope.loaded.state.Cutover
	return len(cutover.Receipts) == 1 && cutover.Pending != nil && *cutover.Pending == scope.intent.Fence.Effect &&
		scope.loaded.stateRevision == scope.intent.Fence.FenceRevision
}

// PreparePostgresReplicationWriterDrain grants one drain of only the admitted
// remote client generations. Empty observations use the separate no-op
// receipt; grant lookup never grants another SQL dispatch.
func (repository *Repository) PreparePostgresReplicationWriterDrain(
	ctx context.Context,
	ref AttemptRef,
	revision, fenceRevision int64,
	request *change.PostgresReplicationWriterDrainPreflight,
	at time.Time,
) (PreparedPostgresReplicationWriterDrain, error) {
	var zero PreparedPostgresReplicationWriterDrain
	scope, err := repository.loadPostgresReplicationWriterDrainScope(ctx, ref, revision, fenceRevision, at)
	if err != nil {
		return zero, err
	}
	if !scope.pending() {
		return zero, invalidPostgresReplicationWriterFence()
	}
	key, receiptKey := postgresReplicationWriterDrainKey(
		ref.WorkID,
	), postgresReplicationWriterDrainObservationKey(
		ref.WorkID,
	)
	rows, err := repository.readExact(ctx, revision, key, receiptKey)
	if err != nil {
		return zero, err
	}
	defer keyvalue.ClearValues(rows)
	row := rows[0]
	guards, err := postgresReplicationStandbyGuards(scope.fence.Change.Conditions, key, row)
	if err != nil {
		return zero, err
	}
	prepared := PreparedPostgresReplicationWriterDrain{Change: workqueue.Change{Conditions: guards}}
	if row != nil {
		grant, err := openPostgresReplicationWriterDrain(ref, revision, row, scope, at)
		if err != nil || request != nil && !request.Equal(grant.Preflight) {
			return zero, invalidPostgresReplicationWriterFence()
		}
		prepared.Grant, prepared.ReplayRevision = grant, grant.Revision
		return prepared, nil
	}
	expires := postgresReplicationWriterDrainExpiry(at, scope.loaded)
	if rows[1] != nil || request == nil || !at.Before(expires) ||
		!validPostgresReplicationWriterDrainPreflight(*request, scope, at) {
		return zero, invalidPostgresReplicationWriterFence()
	}
	prepared.Change.Conditions, err = JoinPostgresCredentialReadConditions(
		guards,
		[]keyvalue.Condition{{Key: receiptKey}},
	)
	if err != nil || len(prepared.Change.Conditions)+1 > keyvalue.MaximumOperations {
		return zero, invalidPostgresReplicationWriterFence()
	}
	preflight := *request
	preflight.Backends = slices.Clone(preflight.Backends)
	raw, err := encode(postgresReplicationWriterDrainKind, storedPostgresReplicationWriterDrain{
		Attempt: ref, Preflight: preflight, AdmittedAt: at, ExpiresAt: expires,
	})
	if err != nil {
		return zero, err
	}
	prepared.Grant = change.PostgresReplicationWriterDrainGrant{
		Preflight:  preflight,
		AdmittedAt: at,
		ExpiresAt:  expires,
	}
	prepared.Change.Mutations = []keyvalue.Mutation{{Type: keyvalue.MutationPut, Key: key, Value: raw}}
	return prepared, nil
}

func openPostgresReplicationWriterDrain(
	ref AttemptRef,
	revision int64,
	row *keyvalue.KeyValue,
	scope postgresReplicationWriterDrainScope,
	at time.Time,
) (change.PostgresReplicationWriterDrainGrant, error) {
	var zero change.PostgresReplicationWriterDrainGrant
	saved, err := decode[storedPostgresReplicationWriterDrain](
		postgresReplicationWriterDrainKind,
		row,
		postgresReplicationWriterDrainKey(ref.WorkID),
		revision,
	)
	if err != nil || row.Version != 1 || saved.Attempt != ref || row.ModRevision <= scope.intent.IsolationRevision ||
		saved.AdmittedAt.After(at) || !saved.AdmittedAt.Before(saved.ExpiresAt) ||
		!saved.ExpiresAt.Equal(postgresReplicationWriterDrainExpiry(saved.AdmittedAt, scope.loaded)) ||
		!validPostgresReplicationWriterDrainPreflight(saved.Preflight, scope, saved.AdmittedAt) {
		return zero, invalidPostgresReplicationWriterFence()
	}
	return change.PostgresReplicationWriterDrainGrant{Preflight: saved.Preflight, Revision: row.ModRevision,
		AdmittedAt: saved.AdmittedAt, ExpiresAt: saved.ExpiresAt, Replay: true}, nil
}

func validPostgresReplicationWriterDrainPreflight(
	preflight change.PostgresReplicationWriterDrainPreflight,
	scope postgresReplicationWriterDrainScope,
	at time.Time,
) bool {
	return preflight.Validate() == nil && preflight.Intent == scope.intent && len(preflight.Backends) > 0 &&
		backupruntime.ValidBackupRuntimeInstant(at) && !preflight.ObservedAt.Before(scope.fence.RecordedAt) &&
		!preflight.ObservedAt.After(at) && at.Sub(preflight.ObservedAt) <= postgresReplicationWriterFencePreflightAge
}

func postgresReplicationWriterDrainExpiry(at time.Time, loaded snapshot) time.Time {
	expires, cutoff := at.Add(
		change.PostgresReplicationWriterDrainWindow,
	), postgresReplicationWriterFenceDeadline(
		loaded,
	)
	if cutoff.Before(expires) {
		return cutoff
	}
	return expires
}
