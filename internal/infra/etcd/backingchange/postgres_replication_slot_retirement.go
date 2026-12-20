package backingchange

import (
	"context"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

const (
	postgresReplicationSlotRetirementKind = "postgres-replication-slot-retirement"
	postgresReplicationSlotRetiredKind    = "postgres-replication-slot-retired"
)

type storedPostgresReplicationSlotRetirement struct {
	Forward             AttemptRef                                        `json:"forward"`
	ObservationEvidence workexecution.Input                               `json:"observation_evidence"`
	ExecutorRevision    int64                                             `json:"executor_revision"`
	Preflight           change.PostgresReplicationSlotRetirementPreflight `json:"preflight"`
	Actor               workexecution.Identity                            `json:"actor"`
	AdmittedAt          time.Time                                         `json:"admitted_at"`
	ExpiresAt           time.Time                                         `json:"expires_at"`
}

type storedPostgresReplicationSlotRetired struct {
	Forward          AttemptRef                            `json:"forward"`
	GrantEvidence    workexecution.Input                   `json:"grant_evidence"`
	ExecutorRevision int64                                 `json:"executor_revision"`
	Retired          change.PostgresReplicationSlotRetired `json:"retired"`
	RecordedAt       time.Time                             `json:"recorded_at"`
}

func postgresReplicationSlotRetirementKey(workID string) string {
	return StateKey(workID) + "/postgres-replication-slot-retirement"
}

func postgresReplicationSlotRetiredKey(workID string) string {
	return StateKey(workID) + "/postgres-replication-slot-retired"
}

type PreparedInterruptedPostgresReplicationSlotRetirement struct {
	Change         workqueue.Change
	Grant          change.PostgresReplicationSlotRetirementGrant
	GrantRevision  int64
	Retired        change.PostgresReplicationSlotRetired
	Evidence       workexecution.Input
	ReplayRevision int64
	Absent         bool
	NoDropRequired bool
}

type postgresReplicationSlotRetirementHistory struct {
	Grant           change.PostgresReplicationSlotRetirementGrant
	GrantEvidence   workexecution.Input
	Retired         change.PostgresReplicationSlotRetired
	RetiredRevision int64
	RetiredEvidence workexecution.Input
	RecordedAt      time.Time
	Conditions      []keyvalue.Condition
}

// PrepareInterruptedPostgresReplicationSlotRetirement conditionally authorizes
// one drop of the observed inactive slot. A nil preflight is lookup-only. An
// already absent slot needs no drop. The native Work remains held.
func (repository *Repository) PrepareInterruptedPostgresReplicationSlotRetirement(
	ctx context.Context,
	ref AttemptRef,
	revision int64,
	actor workexecution.Identity,
	observationRevision int64,
	preflight *change.PostgresReplicationSlotRetirementPreflight,
	at time.Time,
) (PreparedInterruptedPostgresReplicationSlotRetirement, error) {
	var zero PreparedInterruptedPostgresReplicationSlotRetirement
	scope, history, err := repository.readInterruptedPostgresReplicationSlotRetirement(
		ctx,
		ref,
		revision,
		actor,
		observationRevision,
		at,
	)
	if err != nil {
		return zero, err
	}
	result := PreparedInterruptedPostgresReplicationSlotRetirement{
		Change: workqueue.Change{Conditions: history.Conditions},
	}
	if scope.Observation.Absent {
		if preflight != nil {
			return zero, invalidPostgresReplicationSlotRetirement()
		}
		result.NoDropRequired, result.Evidence = true, scope.ObservationEvidence
		return result, nil
	}
	if history.Grant.Revision > 0 {
		if preflight != nil && *preflight != history.Grant.Preflight {
			return zero, invalidPostgresReplicationSlotRetirement()
		}
		result.Grant, result.GrantRevision, result.ReplayRevision = history.Grant, history.Grant.Revision, history.Grant.Revision
		result.Evidence = history.GrantEvidence
		return result, nil
	}
	if preflight == nil {
		result.Absent = true
		return result, nil
	}
	grant := change.PostgresReplicationSlotRetirementGrant{Preflight: *preflight, Actor: actor, AdmittedAt: at,
		ExpiresAt: at.Add(change.PostgresReplicationSlotRetirementWindow)}
	if at.Before(scope.observationRecordedAt) ||
		!validBridgeRetirementActor(ref.Executor, actor, scope.observationActor) ||
		preflight.Validate(scope.Observation, observationRevision, scope.PostgresReplicationSlotRecovery) != nil ||
		!freshPostgresReplicationStandbyObservation(preflight.Observed.ObservedAt, scope.Observation.ObservedAt, at) ||
		at.Sub(preflight.Observed.ObservedAt) > change.PostgresReplicationSlotRetirementWindow ||
		len(history.Conditions)+1 > scope.replicationCleanupGuardLimit() {
		return zero, invalidPostgresReplicationSlotRetirement()
	}
	raw, err := encode(postgresReplicationSlotRetirementKind, storedPostgresReplicationSlotRetirement{
		Forward: ref, ObservationEvidence: scope.ObservationEvidence, ExecutorRevision: scope.executorRevision,
		Preflight: grant.Preflight, Actor: actor, AdmittedAt: at, ExpiresAt: grant.ExpiresAt,
	})
	if err != nil {
		return zero, err
	}
	result.Grant, result.Evidence = grant, evidence(raw, scope.Cutover.Plan)
	result.Change.Mutations = []keyvalue.Mutation{
		{Type: keyvalue.MutationPut, Key: postgresReplicationSlotRetirementKey(ref.WorkID), Value: raw},
	}
	return result, nil
}

// PrepareInterruptedPostgresReplicationSlotRetired records positive absence
// after a consumed grant. It releases neither Work nor network custody.
func (repository *Repository) PrepareInterruptedPostgresReplicationSlotRetired(
	ctx context.Context,
	ref AttemptRef,
	revision int64,
	actor workexecution.Identity,
	observationRevision, grantRevision int64,
	observed *change.PostgresReplicationSlotRetired,
	at time.Time,
) (PreparedInterruptedPostgresReplicationSlotRetirement, error) {
	var zero PreparedInterruptedPostgresReplicationSlotRetirement
	scope, history, err := repository.readInterruptedPostgresReplicationSlotRetirement(
		ctx,
		ref,
		revision,
		actor,
		observationRevision,
		at,
	)
	if err != nil {
		return zero, err
	}
	grant := history.Grant
	if grant.Revision == 0 || grantRevision != grant.Revision {
		return zero, invalidPostgresReplicationSlotRetirement()
	}
	result := PreparedInterruptedPostgresReplicationSlotRetirement{
		Change:        workqueue.Change{Conditions: history.Conditions},
		Grant:         grant,
		GrantRevision: grant.Revision,
	}
	if history.RetiredRevision > 0 {
		if observed != nil && *observed != history.Retired {
			return zero, invalidPostgresReplicationSlotRetirement()
		}
		result.Retired, result.Evidence, result.ReplayRevision = history.Retired, history.RetiredEvidence, history.RetiredRevision
		return result, nil
	}
	if observed == nil {
		result.Absent = true
		return result, nil
	}
	if !matchesInterruptedPostgresReplicationSlotRetired(scope, *observed, grant, actor, at) ||
		len(history.Conditions)+1 > scope.replicationCleanupGuardLimit() {
		return zero, invalidPostgresReplicationSlotRetirement()
	}
	raw, err := encode(postgresReplicationSlotRetiredKind, storedPostgresReplicationSlotRetired{
		Forward: ref, GrantEvidence: history.GrantEvidence, ExecutorRevision: scope.executorRevision, Retired: *observed, RecordedAt: at,
	})
	if err != nil {
		return zero, err
	}
	result.Retired, result.Evidence = *observed, evidence(raw, scope.Cutover.Plan)
	result.Change.Mutations = []keyvalue.Mutation{
		{Type: keyvalue.MutationPut, Key: postgresReplicationSlotRetiredKey(ref.WorkID), Value: raw},
	}
	return result, nil
}

func (repository *Repository) readInterruptedPostgresReplicationSlotRetirement(
	ctx context.Context,
	ref AttemptRef,
	revision int64,
	actor workexecution.Identity,
	observationRevision int64,
	at time.Time,
) (InterruptedPostgresReplicationSlot, postgresReplicationSlotRetirementHistory, error) {
	scope, err := repository.ReadInterruptedPostgresReplicationSlot(ctx, ref, revision, actor, at)
	if err != nil {
		return scope, postgresReplicationSlotRetirementHistory{}, err
	}
	if observationRevision <= 0 || observationRevision != scope.ObservationRevision {
		return scope, postgresReplicationSlotRetirementHistory{}, invalidPostgresReplicationSlotRetirement()
	}
	history := scope.retirement
	if history.Grant.Revision > 0 && history.RetiredRevision == 0 &&
		history.Grant.Actor != actor && at.Before(history.Grant.ExpiresAt) {
		return scope, postgresReplicationSlotRetirementHistory{}, invalidPostgresReplicationSlotRetirement()
	}
	return scope, history, nil
}

func (repository *Repository) readPostgresReplicationSlotRetirementHistory(
	ctx context.Context,
	ref AttemptRef,
	revision int64,
	scope InterruptedPostgresReplicationSlot,
	at time.Time,
) (postgresReplicationSlotRetirementHistory, error) {
	var result postgresReplicationSlotRetirementHistory
	grantKey, receiptKey := postgresReplicationSlotRetirementKey(
		ref.WorkID,
	), postgresReplicationSlotRetiredKey(
		ref.WorkID,
	)
	rows, err := repository.readExact(ctx, revision, grantKey, receiptKey)
	if err != nil {
		return result, err
	}
	defer keyvalue.ClearValues(rows)
	guard := []keyvalue.Condition{{Key: grantKey}, {Key: receiptKey}}
	if row := rows[0]; row != nil {
		saved, err := decode[storedPostgresReplicationSlotRetirement](
			postgresReplicationSlotRetirementKind,
			row,
			grantKey,
			revision,
		)
		grant := change.PostgresReplicationSlotRetirementGrant{
			Preflight:  saved.Preflight,
			Actor:      saved.Actor,
			Revision:   row.ModRevision,
			AdmittedAt: saved.AdmittedAt,
			ExpiresAt:  saved.ExpiresAt,
			Replay:     true,
		}
		if err != nil || row.Version != 1 || saved.Forward != ref ||
			saved.ObservationEvidence != scope.ObservationEvidence ||
			!validBridgeRetirementActor(ref.Executor, saved.Actor, scope.observationActor) ||
			!validPostgresReplicationSlotRetirementSession(
				scope,
				saved.Actor,
				saved.ExecutorRevision,
				row.ModRevision,
			) ||
			grant.AdmittedAt.Before(scope.observationRecordedAt) ||
			grant.AdmittedAt.After(at) ||
			!grant.ExpiresAt.Equal(grant.AdmittedAt.Add(change.PostgresReplicationSlotRetirementWindow)) ||
			grant.Validate(
				scope.Observation,
				scope.ObservationRevision,
				scope.PostgresReplicationSlotRecovery,
				ref.Executor,
				scope.Replacement,
			) != nil {
			return postgresReplicationSlotRetirementHistory{}, invalidPostgresReplicationSlotRetirement()
		}
		result.Grant, result.GrantEvidence = grant, evidence(row.Value, scope.Cutover.Plan)
		guard[0].ModRevision = row.ModRevision
	}
	if row := rows[1]; row != nil {
		saved, err := decode[storedPostgresReplicationSlotRetired](
			postgresReplicationSlotRetiredKind,
			row,
			receiptKey,
			revision,
		)
		if err != nil || row.Version != 1 || result.Grant.Revision == 0 || row.ModRevision <= result.Grant.Revision ||
			saved.Forward != ref || saved.GrantEvidence != result.GrantEvidence ||
			!validBridgeRetirementActor(ref.Executor, scope.Replacement, saved.Retired.Actor) ||
			!validPostgresReplicationSlotRetirementSession(
				scope,
				saved.Retired.Actor,
				saved.ExecutorRevision,
				row.ModRevision,
			) ||
			saved.RecordedAt.After(
				at,
			) || !matchesInterruptedPostgresReplicationSlotRetired(scope, saved.Retired, result.Grant, saved.Retired.Actor, saved.RecordedAt) {
			return postgresReplicationSlotRetirementHistory{}, invalidPostgresReplicationSlotRetirement()
		}
		result.Retired, result.RetiredRevision, result.RetiredEvidence, result.RecordedAt =
			saved.Retired, row.ModRevision, evidence(row.Value, scope.Cutover.Plan), saved.RecordedAt
		guard[1].ModRevision = row.ModRevision
	}
	result.Conditions, err = scope.joinReplicationCleanupConditions(scope.Conditions, guard)
	return result, err
}

func validPostgresReplicationSlotRetirementSession(
	scope InterruptedPostgresReplicationSlot,
	actor workexecution.Identity,
	executorRevision, rowRevision int64,
) bool {
	return executorRevision > max(scope.Grant.Revision, scope.ReceiptRevision) && executorRevision < rowRevision &&
		executorRevision <= scope.executorRevision && (actor == scope.Replacement || rowRevision < scope.executorRevision)
}

func matchesInterruptedPostgresReplicationSlotRetired(
	scope InterruptedPostgresReplicationSlot,
	retired change.PostgresReplicationSlotRetired,
	grant change.PostgresReplicationSlotRetirementGrant,
	actor workexecution.Identity,
	at time.Time,
) bool {
	return validBridgeRetirementActor(scope.Forward.Executor, actor, grant.Actor) &&
		retired.Validate(grant, scope.PostgresReplicationSlotRecovery, actor) == nil &&
		freshPostgresReplicationStandbyObservation(retired.Observed.ObservedAt, grant.AdmittedAt, at)
}

func invalidPostgresReplicationSlotRetirement() error {
	return conflict("PostgreSQL Slot retirement requires the exact inactive observation and one consumed drop grant")
}
