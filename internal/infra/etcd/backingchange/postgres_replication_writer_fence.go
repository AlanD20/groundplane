package backingchange

import (
	"context"
	"slices"
	"strings"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/infra/etcd/backupruntime"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

const (
	postgresReplicationWriterFenceKind         = "backing-change-postgres-replication-writer-fence"
	postgresReplicationWriterFencePreflightAge = 10 * time.Second
)

// PostgresReplicationWriterFenceAuthority must come from the Controller's
// installed topology or applied runtime owner. The request's endpoint is
// checked against it and cannot supply independent disconnect authority.
type PostgresReplicationWriterFenceAuthority struct {
	Binding    change.PostgresReplicationWriterFenceBinding
	Conditions []keyvalue.Condition
}

type storedPostgresReplicationWriterFence struct {
	Attempt       AttemptRef                                         `json:"attempt"`
	Preflight     change.PostgresReplicationWriterFencePreflight     `json:"preflight"`
	ServingGuards []keyvalue.Condition                               `json:"serving_guards"`
	AdmittedAt    time.Time                                          `json:"admitted_at"`
	ExpiresAt     time.Time                                          `json:"expires_at"`
	Recovery      change.PostgresReplicationWriterFenceGrantRecovery `json:"recovery,omitzero"`
}

func (saved storedPostgresReplicationWriterFence) grant(
	revision int64,
	replay bool,
) change.PostgresReplicationWriterFenceGrant {
	return change.PostgresReplicationWriterFenceGrant{Preflight: saved.Preflight, Revision: revision, Replay: replay,
		AdmittedAt: saved.AdmittedAt, ExpiresAt: saved.ExpiresAt, Recovery: saved.Recovery}
}

type PreparedPostgresReplicationWriterFence struct {
	Change         workqueue.Change
	Grant          change.PostgresReplicationWriterFenceGrant
	Standby        change.PostgresReplicationVerifiedStandby
	ReplayRevision int64
}

func postgresReplicationWriterFenceKey(workID string) string {
	return StateKey(workID) + "/postgres-replication-writer-fence"
}

// PreparePostgresReplicationWriterFence admits one disconnect of the exact
// original serving endpoint under the pending FenceOriginal. Replay reopens
// the consumed admission for observation and cannot dispatch again.
func (repository *Repository) PreparePostgresReplicationWriterFence(
	ctx context.Context,
	ref AttemptRef,
	revision, fenceRevision int64,
	authority *PostgresReplicationWriterFenceAuthority,
	request *change.PostgresReplicationWriterFencePreflight,
	at time.Time,
) (PreparedPostgresReplicationWriterFence, error) {
	var zero PreparedPostgresReplicationWriterFence
	loaded, err := repository.load(ctx, ref, revision)
	if err != nil {
		return zero, err
	}
	pending := loaded.state.Cutover.Pending
	checkpoint := loaded.view.Checkpoint.Record
	if loaded.state.Plan.Operation != change.ChangeRuntime || pending == nil || pending.Step != change.FenceOriginal ||
		pending.Sequence != 2 || loaded.stateRevision != fenceRevision || checkpoint == nil || checkpoint.Sequence != 3 ||
		!backupruntime.ValidBackupRuntimeInstant(at) || at.Before(checkpoint.RecordedAt) {
		return zero, invalidPostgresReplicationWriterFence()
	}
	parent, err := repository.PrepareGrant(ctx, ref, revision, 2, at)
	if err != nil {
		return zero, err
	}
	if parent.ReplayRevision != fenceRevision || parent.Effect != *pending || len(parent.Change.Mutations) != 0 {
		keyvalue.ClearMutationValues(parent.Change.Mutations)
		return zero, invalidPostgresReplicationWriterFence()
	}
	standby, err := repository.readPostgresReplicationVerifiedStandby(ctx, ref, loaded, at)
	if err != nil {
		return zero, err
	}
	key := postgresReplicationWriterFenceKey(ref.WorkID)
	rows, err := repository.readExact(ctx, revision, key, ReceiptKey(ref.WorkID, 2), GrantKey(ref.WorkID, 2))
	if err != nil {
		return zero, err
	}
	defer keyvalue.ClearValues(rows)
	row := rows[0]
	if rows[1] != nil || rows[2] == nil || rows[2].Version != 1 || rows[2].ModRevision != fenceRevision {
		return zero, invalidPostgresReplicationWriterFence()
	}
	cutoff := postgresReplicationWriterFenceDeadline(loaded)
	saved, replayRevision, err := openPostgresReplicationWriterFence(ref, revision, row, authority, request, cutoff, at)
	if err != nil {
		return zero, err
	}
	intent, err := change.NewPostgresReplicationWriterFenceIntent(*pending, fenceRevision, standby.Standby,
		standby.Revision, saved.Preflight.Intent.Binding)
	if err != nil || intent.Binding.Mode != loaded.state.Plan.Mode ||
		!validPostgresReplicationWriterFencePreflight(
			saved.Preflight,
			intent,
			checkpoint.RecordedAt,
			saved.AdmittedAt,
		) {
		return zero, invalidPostgresReplicationWriterFence()
	}
	serving, err := repository.readPostgresReplicationWriterFenceServingGuards(ctx, revision, saved.ServingGuards)
	if err != nil {
		return zero, err
	}
	guards, err := JoinPostgresCredentialReadConditions(parent.Change.Conditions, standby.Conditions, serving,
		[]keyvalue.Condition{{Key: ReceiptKey(ref.WorkID, 2)}})
	if err != nil {
		return zero, err
	}
	guards, err = postgresReplicationStandbyGuards(guards, key, row)
	if err != nil {
		return zero, err
	}
	result := PreparedPostgresReplicationWriterFence{
		Change:         workqueue.Change{Conditions: guards},
		Standby:        standby.Standby,
		ReplayRevision: replayRevision,
		Grant:          saved.grant(replayRevision, replayRevision > 0),
	}
	if replayRevision != 0 {
		return result, nil
	}
	raw, err := encode(postgresReplicationWriterFenceKind, saved)
	if err != nil {
		return zero, err
	}
	result.Change.Mutations = []keyvalue.Mutation{{Type: keyvalue.MutationPut, Key: key, Value: raw}}
	return result, nil
}

func openPostgresReplicationWriterFence(
	ref AttemptRef,
	revision int64,
	row *keyvalue.KeyValue,
	authority *PostgresReplicationWriterFenceAuthority,
	request *change.PostgresReplicationWriterFencePreflight,
	cutoff, at time.Time,
) (storedPostgresReplicationWriterFence, int64, error) {
	var zero storedPostgresReplicationWriterFence
	if row == nil {
		expires := postgresReplicationWriterFenceExpiry(at, cutoff)
		if authority == nil || request == nil || request.Intent.Binding != authority.Binding || !at.Before(expires) {
			return zero, 0, invalidPostgresReplicationWriterFence()
		}
		return storedPostgresReplicationWriterFence{
			Attempt:       ref,
			Preflight:     *request,
			ServingGuards: orderedWriterFenceServingGuards(authority.Conditions),
			AdmittedAt:    at,
			ExpiresAt:     expires,
		}, 0, nil
	}
	key := postgresReplicationWriterFenceKey(ref.WorkID)
	saved, err := decode[storedPostgresReplicationWriterFence](postgresReplicationWriterFenceKind, row, key, revision)
	expectedExpiry := postgresReplicationWriterFenceExpiry(saved.AdmittedAt, cutoff)
	if saved.Recovery != (change.PostgresReplicationWriterFenceGrantRecovery{}) {
		expectedExpiry = saved.AdmittedAt.Add(change.PostgresReplicationWriterFenceWindow)
		if saved.AdmittedAt.Before(cutoff) || request != nil || authority != nil {
			return zero, 0, invalidPostgresReplicationWriterFence()
		}
	}
	if err != nil || row.Version != 1 || saved.Attempt != ref ||
		row.ModRevision <= saved.Preflight.Intent.FenceRevision ||
		saved.AdmittedAt.After(at) ||
		!saved.ExpiresAt.Equal(expectedExpiry) ||
		!saved.AdmittedAt.Before(saved.ExpiresAt) ||
		(request != nil && *request != saved.Preflight) ||
		(authority != nil && (authority.Binding != saved.Preflight.Intent.Binding ||
			!slices.Equal(orderedWriterFenceServingGuards(authority.Conditions), saved.ServingGuards))) {
		return zero, 0, invalidPostgresReplicationWriterFence()
	}
	return saved, row.ModRevision, nil
}

func (repository *Repository) readPostgresReplicationWriterFenceServingGuards(ctx context.Context, revision int64,
	guards []keyvalue.Condition,
) ([]keyvalue.Condition, error) {
	if len(guards) == 0 || len(guards) >= keyvalue.MaximumOperations {
		return nil, invalidPostgresReplicationWriterFence()
	}
	keys := make([]string, len(guards))
	hasAnchor := false
	for index, guard := range guards {
		if guard.Key == "" || guard.Prefix || guard.ModRevision < 0 || guard.ModRevision > revision ||
			index > 0 && guards[index-1].Key >= guard.Key {
			return nil, invalidPostgresReplicationWriterFence()
		}
		keys[index] = guard.Key
		hasAnchor = hasAnchor || guard.ModRevision > 0
	}
	if !hasAnchor {
		return nil, invalidPostgresReplicationWriterFence()
	}
	rows, err := repository.readExact(ctx, revision, keys...)
	if err != nil {
		return nil, err
	}
	defer keyvalue.ClearValues(rows)
	for index, guard := range guards {
		if !keyvalue.ConditionMatchesRead(guard, rows[index]) {
			return nil, invalidPostgresReplicationWriterFence()
		}
	}
	return guards, nil
}

func orderedWriterFenceServingGuards(conditions []keyvalue.Condition) []keyvalue.Condition {
	ordered := slices.Clone(conditions)
	slices.SortFunc(ordered, func(left, right keyvalue.Condition) int { return strings.Compare(left.Key, right.Key) })
	return ordered
}

func validPostgresReplicationWriterFencePreflight(preflight change.PostgresReplicationWriterFencePreflight,
	intent change.PostgresReplicationWriterFenceIntent, earliest, admitted time.Time,
) bool {
	return preflight.Intent == intent && preflight.ExactlyReviewedEndpoints &&
		backupruntime.ValidBackupRuntimeInstant(
			preflight.ObservedAt,
		) && backupruntime.ValidBackupRuntimeInstant(admitted) &&
		!preflight.ObservedAt.Before(earliest) && !preflight.ObservedAt.After(admitted) &&
		admitted.Sub(preflight.ObservedAt) <= postgresReplicationWriterFencePreflightAge
}

func validStoredPostgresReplicationWriterFencePreflight(saved storedPostgresReplicationWriterFence,
	intent change.PostgresReplicationWriterFenceIntent, earliest time.Time,
) bool {
	if saved.Recovery == (change.PostgresReplicationWriterFenceGrantRecovery{}) {
		return validPostgresReplicationWriterFencePreflight(saved.Preflight, intent, earliest, saved.AdmittedAt)
	}
	preflight := saved.Preflight
	return preflight.Intent == intent && preflight.ExactlyReviewedEndpoints &&
		backupruntime.ValidBackupRuntimeInstant(
			preflight.ObservedAt,
		) && backupruntime.ValidBackupRuntimeInstant(saved.AdmittedAt) &&
		!preflight.ObservedAt.Before(earliest) && !preflight.ObservedAt.After(saved.AdmittedAt)
}

func postgresReplicationWriterFenceExpiry(at, cutoff time.Time) time.Time {
	expires := at.Add(change.PostgresReplicationWriterFenceWindow)
	if cutoff.Before(expires) {
		return cutoff
	}
	return expires
}

func postgresReplicationWriterFenceDeadline(loaded snapshot) time.Time {
	cutoff := loaded.view.Attempt.Attempt.Deadline.UTC().Truncate(time.Second)
	if taskDeadline := loaded.view.Work.Task.Task.Deadline; taskDeadline.Before(cutoff) {
		return taskDeadline
	}
	return cutoff
}

func invalidPostgresReplicationWriterFence() error {
	return conflict(
		"PostgreSQL replication writer fence requires the exact serving endpoint, private bridge and running Work authority",
	)
}
