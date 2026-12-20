package backingchange

import (
	"context"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/recordcodec"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

const (
	managedPostgresRollbackFenceGrantKind  = "backing-change-managed-postgres-rollback-fence-grant"
	managedPostgresRollbackFenceActionKind = "backing-change-managed-postgres-rollback-fence-action"
)

type storedManagedPostgresRollbackFenceGrant struct {
	Attempt           AttemptRef            `json:"attempt"`
	Effect            change.RollbackEffect `json:"effect"`
	PreflightRevision int64                 `json:"preflight_revision"`
	PreflightProof    workexecution.Input   `json:"preflight_proof"`
	RecordedAt        time.Time             `json:"recorded_at"`
}

type ManagedPostgresRollbackFenceActionRequest struct {
	GrantRevision int64                 `json:"grant_revision"`
	Effect        change.RollbackEffect `json:"effect"`
	Action        PostgresFenceAction   `json:"action"`
}

type storedManagedPostgresRollbackFenceAction struct {
	Attempt    AttemptRef                                                  `json:"attempt"`
	Request    ManagedPostgresRollbackFenceActionRequest                   `json:"request"`
	RecordedAt time.Time                                                   `json:"recorded_at"`
	Takeover   *executionplan.ManagedPostgresRollbackShutdownTakeoverScope `json:"takeover,omitempty"`
}

// PrepareManagedPostgresRollbackFenceGrant opens the exact committed preflight
// and reserves the first reverse effect. Host mutations still require their
// own admissions. The original observation and grant remain immutable.
func (repository *Repository) PrepareManagedPostgresRollbackFenceGrant(
	ctx context.Context,
	ref AttemptRef,
	revision, preflightRevision int64,
	at time.Time,
) (PreparedPostgresRollbackFenceGrant, error) {
	var zero PreparedPostgresRollbackFenceGrant
	bound, err := repository.readManagedPostgresRollbackAssignment(ctx, ref, revision)
	if err != nil {
		return zero, err
	}
	defer clearManagedPostgresRollbackSource(&bound.source)
	granted, err := repository.readManagedPostgresRollbackFence(ctx, ref, revision, bound, at)
	if err != nil {
		return zero, err
	}
	if preflightRevision != granted.record.PreflightRevision {
		return zero, conflict("Managed PostgreSQL rollback fence requires its exact preflight receipt revision")
	}
	prepared := PreparedPostgresRollbackFenceGrant{
		Change: workqueue.Change{Conditions: granted.conditions}, Effect: granted.record.Effect,
		ReplayRevision: granted.revision, RecordedAt: granted.record.RecordedAt,
	}
	if granted.revision != 0 {
		return prepared, nil
	}
	if bound.view.Checkpoint.Record != nil {
		return zero, conflict("Managed PostgreSQL rollback cannot grant a new fence after its checkpoint")
	}
	if at.Sub(granted.observedAt) > postgresRollbackPreflightAge {
		return zero, conflict("Managed PostgreSQL rollback preflight expired before its first fence grant")
	}
	if err := repository.checkLogicalPostgresRollbackFenceBudget(ctx, ref, bound.view, bound.source.Forward,
		bound.source.ForwardAttempt, bound.source.replacementAccessRevision, bound.conditions, bound.locks,
		bound.stateRevision); err != nil {
		return zero, err
	}
	raw, err := encode(managedPostgresRollbackFenceGrantKind, granted.record)
	if err != nil {
		return zero, err
	}
	prepared.Change.Mutations = []keyvalue.Mutation{
		{Type: keyvalue.MutationPut, Key: managedPostgresRollbackFenceGrantKey(ref.WorkID), Value: raw},
	}
	if err := validatePostgresRollbackCheckpointBounds(prepared.Change.Conditions, prepared.Change.Mutations); err != nil {
		clear(raw)
		return zero, err
	}
	return prepared, nil
}

type managedPostgresRollbackFence struct {
	record     storedManagedPostgresRollbackFenceGrant
	revision   int64
	observedAt time.Time
	conditions []keyvalue.Condition
	deadline   time.Time
}

func (repository *Repository) readManagedPostgresRollbackFence(ctx context.Context, ref AttemptRef, revision int64,
	bound managedPostgresRollbackAssignment, at time.Time,
) (managedPostgresRollbackFence, error) {
	var zero managedPostgresRollbackFence
	view := bound.view
	attempt := view.Attempt.Attempt
	historical := at.IsZero() && bound.readOnly
	if view.Work.Item.Item.Phase != workexecution.Running || attempt.StartedAt == nil || !historical &&
		(!recordcodec.IsCanonicalUTC(at) || at.Before(*attempt.StartedAt) || !at.Before(attempt.Deadline) || !at.Before(view.Work.Task.Task.Deadline)) {
		return zero, conflict("Managed PostgreSQL rollback can only fence during its running attempt window")
	}
	preflightKey, grantKey := managedPostgresRollbackPreflightKey(
		ref.WorkID,
	), managedPostgresRollbackFenceGrantKey(
		ref.WorkID,
	)
	rows, err := repository.readExact(ctx, revision, preflightKey, grantKey)
	if err != nil {
		return zero, err
	}
	defer keyvalue.ClearValues(rows)
	preflight, err := openManagedPostgresRollbackPreflight(
		rows[0],
		preflightKey,
		revision,
		ref,
		bound,
		bound.delivery(),
	)
	if err != nil {
		return zero, err
	}
	if !historical && at.Before(preflight.RecordedAt) {
		return zero, conflict("Managed PostgreSQL rollback fence cannot predate its preflight receipt")
	}
	pending, err := bound.progress.Begin(bound.source.Plan)
	if err != nil {
		return zero, err
	}
	if pending.Pending == nil || pending.Pending.Sequence != 1 || pending.Pending.Step != change.FenceCurrent {
		return zero, conflict("Managed PostgreSQL rollback first effect must fence the current primary")
	}
	record := storedManagedPostgresRollbackFenceGrant{
		Attempt:           ref,
		Effect:            *pending.Pending,
		PreflightRevision: rows[0].ModRevision,
		PreflightProof:    preflight.Proof,
		RecordedAt:        at,
	}
	grantRevision := rollbackOptionalRevision(rows[1])
	if historical && grantRevision == 0 {
		return zero, conflict("Managed PostgreSQL rollback readback requires the committed fence grant")
	}
	if row := rows[1]; row != nil {
		stored, err := decode[storedManagedPostgresRollbackFenceGrant](
			managedPostgresRollbackFenceGrantKind,
			row,
			grantKey,
			revision,
		)
		if err != nil || row.Version != 1 || row.ModRevision <= record.PreflightRevision ||
			!recordcodec.IsCanonicalUTC(stored.RecordedAt) || stored.RecordedAt.Before(preflight.RecordedAt) ||
			!stored.RecordedAt.Before(attempt.Deadline) || !stored.RecordedAt.Before(view.Work.Task.Task.Deadline) ||
			!historical &&
				stored.RecordedAt.After(
					at,
				) || stored.RecordedAt.Sub(preflight.Observation.ObservedAt) > postgresRollbackPreflightAge {
			return zero, conflict("Managed PostgreSQL rollback fence could not reopen its original admission")
		}
		record.RecordedAt = stored.RecordedAt
		if record != stored {
			return zero, conflict("Managed PostgreSQL rollback fence admission differs from its preflight and effect")
		}
	}
	var claims []keyvalue.Condition
	// Terminal settlement checks the same claims through ReadCompletionAt.
	// Reopening immutable observations for that path cannot authorize effects.
	if !bound.readOnly {
		claims, err = repository.work.ReadRunningClaimGuards(ctx, view)
		if err != nil {
			return zero, err
		}
	}
	conditions, err := keyvalue.MergeExactGuards(bound.conditions, append(
		claims,
		keyvalue.Condition{
			Key:         preflightKey,
			ModRevision: record.PreflightRevision,
		},
		keyvalue.Condition{Key: grantKey, ModRevision: grantRevision},
	))
	if err != nil {
		return zero, err
	}
	deadline := attempt.Deadline
	if view.Work.Task.Task.Deadline.Before(deadline) {
		deadline = view.Work.Task.Task.Deadline
	}
	return managedPostgresRollbackFence{
		record:     record,
		revision:   grantRevision,
		observedAt: preflight.Observation.ObservedAt,
		conditions: conditions,
		deadline:   deadline,
	}, nil
}

// PrepareManagedPostgresRollbackFenceAction permits each Docker write once.
// A replay only returns the original admission for physical readback.
func (repository *Repository) PrepareManagedPostgresRollbackFenceAction(
	ctx context.Context,
	ref AttemptRef,
	revision int64,
	request ManagedPostgresRollbackFenceActionRequest,
	at time.Time,
) (PreparedPostgresFenceAction, error) {
	var zero PreparedPostgresFenceAction
	if request.Action != PostgresFenceDisableRestart && request.Action != PostgresFenceRequestShutdown {
		return zero, conflict("Managed PostgreSQL rollback cannot admit this fence action")
	}
	bound, err := repository.readManagedPostgresRollbackAssignment(ctx, ref, revision)
	if err != nil {
		return zero, err
	}
	defer clearManagedPostgresRollbackSource(&bound.source)
	granted, err := repository.readManagedPostgresRollbackFence(ctx, ref, revision, bound, at)
	if err != nil {
		return zero, err
	}
	if granted.revision <= 0 || request.GrantRevision != granted.revision || request.Effect != granted.record.Effect {
		return zero, conflict("Managed PostgreSQL rollback fence action differs from its committed grant")
	}
	actions, err := repository.readManagedPostgresRollbackFenceActions(ctx, ref, revision, granted)
	if err != nil {
		return zero, err
	}
	prepared := PreparedPostgresFenceAction{
		Change:         workqueue.Change{Conditions: append(granted.conditions, actions.Conditions...)},
		ReplayRevision: actions.DisabledRevision,
	}
	if request.Action == PostgresFenceRequestShutdown {
		if actions.DisabledRevision == 0 || at.Before(actions.DisabledAt) {
			return zero, conflict("Managed PostgreSQL rollback shutdown requires prior restart exclusion admission")
		}
		prepared.ReplayRevision = actions.ShutdownRevision
	}
	if at.Before(actions.DisabledAt) || at.Before(actions.ShutdownAt) {
		return zero, conflict("Managed PostgreSQL rollback fence action predates its recorded admission")
	}
	if prepared.ReplayRevision != 0 {
		return prepared, nil
	}
	if bound.view.Checkpoint.Record != nil {
		return zero, conflict("Managed PostgreSQL rollback cannot admit another fence action after its checkpoint")
	}
	raw, err := encode(
		managedPostgresRollbackFenceActionKind,
		storedManagedPostgresRollbackFenceAction{Attempt: ref, Request: request, RecordedAt: at},
	)
	if err != nil {
		return zero, err
	}
	prepared.Change.Mutations = []keyvalue.Mutation{
		{
			Type:  keyvalue.MutationPut,
			Key:   managedPostgresRollbackFenceActionKey(ref.WorkID, request.Action),
			Value: raw,
		},
	}
	if err := validatePostgresRollbackCheckpointBounds(prepared.Change.Conditions, prepared.Change.Mutations); err != nil {
		clear(raw)
		return zero, err
	}
	return prepared, nil
}

func (repository *Repository) readManagedPostgresRollbackFenceActions(
	ctx context.Context,
	ref AttemptRef,
	revision int64,
	granted managedPostgresRollbackFence,
) (postgresFenceActions, error) {
	var zero postgresFenceActions
	kinds := [...]PostgresFenceAction{PostgresFenceDisableRestart, PostgresFenceRequestShutdown}
	keys := []string{
		managedPostgresRollbackFenceActionKey(ref.WorkID, kinds[0]),
		managedPostgresRollbackFenceActionKey(ref.WorkID, kinds[1]),
	}
	rows, err := repository.readExact(ctx, revision, keys...)
	if err != nil {
		return zero, err
	}
	defer keyvalue.ClearValues(rows)
	var guards [2]keyvalue.Condition
	var times [2]time.Time
	var historicalLease keyvalue.Condition
	var takeover *executionplan.ManagedPostgresRollbackShutdownTakeoverScope
	for i, key := range keys {
		guards[i] = keyvalue.Condition{Key: key, ModRevision: rollbackOptionalRevision(rows[i])}
		if row := rows[i]; row != nil {
			stored, err := decode[storedManagedPostgresRollbackFenceAction](
				managedPostgresRollbackFenceActionKind,
				row,
				key,
				revision,
			)
			expected := ManagedPostgresRollbackFenceActionRequest{
				GrantRevision: granted.revision,
				Effect:        granted.record.Effect,
				Action:        kinds[i],
			}
			if err != nil || row.Version != 1 || row.ModRevision <= granted.revision || stored.Attempt != ref ||
				stored.Request != expected ||
				!recordcodec.IsCanonicalUTC(stored.RecordedAt) ||
				stored.RecordedAt.Before(granted.record.RecordedAt) {
				return zero, conflict("Managed PostgreSQL rollback fence action differs from its exact first admission")
			}
			if stored.Takeover != nil {
				if kinds[i] != PostgresFenceRequestShutdown || guards[0].ModRevision <= granted.revision {
					return zero, conflict(
						"Managed PostgreSQL rollback shutdown takeover requires its exact restart exclusion",
					)
				}
				historicalLease, err = repository.verifyManagedPostgresRollbackShutdownTakeoverDispatch(
					ctx,
					ref,
					revision,
					row.ModRevision,
					granted,
					guards[0].ModRevision,
					times[0],
					stored,
				)
				if err != nil {
					return zero, err
				}
				takeover = stored.Takeover
			} else if !stored.RecordedAt.Before(granted.deadline) {
				return zero, conflict("Managed PostgreSQL rollback fence action is outside its original execution window")
			}
			times[i] = stored.RecordedAt
		}
	}
	disabled, shutdown := guards[0].ModRevision, guards[1].ModRevision
	if shutdown != 0 && (disabled == 0 || disabled >= shutdown || times[1].Before(times[0])) {
		return zero, conflict("Managed PostgreSQL rollback shutdown predates restart exclusion admission")
	}
	conditions := guards[:]
	if historicalLease.Key != "" {
		conditions = append(conditions, historicalLease)
	}
	return postgresFenceActions{Conditions: conditions, DisabledRevision: disabled, ShutdownRevision: shutdown,
		DisabledAt: times[0], ShutdownAt: times[1], ShutdownTakeover: takeover}, nil
}

func managedPostgresRollbackFenceGrantKey(workID string) string {
	return managedPostgresRollbackStateKey(workID) + "/fence-current-grant"
}

func managedPostgresRollbackFenceActionKey(workID string, action PostgresFenceAction) string {
	return managedPostgresRollbackStateKey(workID) + "/fence-current-action/" + string(action)
}
