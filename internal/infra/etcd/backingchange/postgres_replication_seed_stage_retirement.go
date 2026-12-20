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
	postgresReplicationSeedStageRetirementKind = "postgres-replication-seed-stage-retirement"
	postgresReplicationSeedStageRetiredKind    = "postgres-replication-seed-stage-retired"
)

type postgresReplicationSlotAbsence struct {
	Revision   int64
	Evidence   workexecution.Input
	Actor      workexecution.Identity
	ObservedAt time.Time
	RecordedAt time.Time
}

func (scope InterruptedPostgresReplicationSlot) seedStageSlotAbsence() postgresReplicationSlotAbsence {
	if scope.ObservationRevision > 0 && scope.Observation.Absent {
		return postgresReplicationSlotAbsence{Revision: scope.ObservationRevision, Evidence: scope.ObservationEvidence,
			Actor: scope.observationActor, ObservedAt: scope.Observation.ObservedAt, RecordedAt: scope.observationRecordedAt}
	}
	if scope.retirement.RetiredRevision > 0 {
		return postgresReplicationSlotAbsence{
			Revision:   scope.retirement.RetiredRevision,
			Evidence:   scope.retirement.RetiredEvidence,
			Actor:      scope.retirement.Retired.Actor,
			ObservedAt: scope.retirement.Retired.Observed.ObservedAt,
			RecordedAt: scope.retirement.RecordedAt,
		}
	}
	return postgresReplicationSlotAbsence{}
}

type storedPostgresReplicationSeedStageRetirement struct {
	Forward             AttemptRef                                   `json:"forward"`
	SlotAbsenceEvidence workexecution.Input                          `json:"slot_absence_evidence"`
	ExecutorRevision    int64                                        `json:"executor_revision"`
	Preflight           change.PostgresReplicationSeedStagePreflight `json:"preflight"`
	Actor               workexecution.Identity                       `json:"actor"`
	AdmittedAt          time.Time                                    `json:"admitted_at"`
	ExpiresAt           time.Time                                    `json:"expires_at"`
}

type storedPostgresReplicationSeedStageRetired struct {
	Forward          AttemptRef                                 `json:"forward"`
	GrantEvidence    workexecution.Input                        `json:"grant_evidence"`
	ExecutorRevision int64                                      `json:"executor_revision"`
	Retired          change.PostgresReplicationSeedStageRetired `json:"retired"`
	RecordedAt       time.Time                                  `json:"recorded_at"`
}

func postgresReplicationSeedStageRetirementKey(workID string) string {
	return StateKey(workID) + "/postgres-replication-seed-stage-retirement"
}

func postgresReplicationSeedStageRetiredKey(workID string) string {
	return StateKey(workID) + "/postgres-replication-seed-stage-retired"
}

type PreparedInterruptedPostgresReplicationSeedStageRetirement struct {
	Change         workqueue.Change
	Grant          change.PostgresReplicationSeedStageGrant
	GrantRevision  int64
	Retired        change.PostgresReplicationSeedStageRetired
	Evidence       workexecution.Input
	ReplayRevision int64
	Absent         bool
}

type postgresReplicationSeedStageRetirementHistory struct {
	Grant           change.PostgresReplicationSeedStageGrant
	GrantEvidence   workexecution.Input
	Retired         change.PostgresReplicationSeedStageRetired
	RetiredRevision int64
	RetiredEvidence workexecution.Input
	RecordedAt      time.Time
	Conditions      []keyvalue.Condition
}

// PrepareInterruptedPostgresReplicationSeedStageRetirement authorizes only the
// exact unused private seed stage after positive Slot absence. A nil preflight
// returns saved authority for readback, or positive absence of an admission.
func (repository *Repository) PrepareInterruptedPostgresReplicationSeedStageRetirement(
	ctx context.Context,
	ref AttemptRef,
	revision int64,
	actor workexecution.Identity,
	slotAbsenceRevision int64,
	preflight *change.PostgresReplicationSeedStagePreflight,
	at time.Time,
) (PreparedInterruptedPostgresReplicationSeedStageRetirement, error) {
	var zero PreparedInterruptedPostgresReplicationSeedStageRetirement
	scope, err := repository.readInterruptedPostgresReplicationSeedStageRetirement(
		ctx,
		ref,
		revision,
		actor,
		slotAbsenceRevision,
		at,
	)
	if err != nil {
		return zero, err
	}
	history := scope.seedStageRetirement
	result := PreparedInterruptedPostgresReplicationSeedStageRetirement{
		Change: workqueue.Change{Conditions: scope.Conditions},
	}
	if history.Grant.Revision > 0 {
		if preflight != nil && *preflight != history.Grant.Preflight {
			return zero, invalidPostgresReplicationSeedStageRetirement()
		}
		result.Grant, result.GrantRevision, result.ReplayRevision = history.Grant, history.Grant.Revision, history.Grant.Revision
		result.Evidence = history.GrantEvidence
		return result, nil
	}
	if preflight == nil {
		result.Absent = true
		return result, nil
	}
	anchor := scope.seedStageSlotAbsence()
	grant := change.PostgresReplicationSeedStageGrant{Preflight: *preflight, Actor: actor, AdmittedAt: at,
		ExpiresAt: at.Add(change.PostgresReplicationSeedStageRetirementWindow)}
	if at.Before(anchor.RecordedAt) || !validBridgeRetirementActor(ref.Executor, actor, anchor.Actor) ||
		preflight.Validate(scope.Forward, anchor.Revision) != nil ||
		!freshPostgresReplicationStandbyObservation(preflight.ObservedAt, anchor.ObservedAt, at) ||
		at.Sub(preflight.ObservedAt) > change.PostgresReplicationSeedStageRetirementWindow ||
		len(scope.Conditions)+1 > scope.replicationCleanupGuardLimit() {
		return zero, invalidPostgresReplicationSeedStageRetirement()
	}
	raw, err := encode(postgresReplicationSeedStageRetirementKind, storedPostgresReplicationSeedStageRetirement{
		Forward: ref, SlotAbsenceEvidence: anchor.Evidence, ExecutorRevision: scope.executorRevision,
		Preflight: *preflight, Actor: actor, AdmittedAt: at, ExpiresAt: grant.ExpiresAt,
	})
	if err != nil {
		return zero, err
	}
	result.Grant, result.Evidence = grant, evidence(raw, scope.Cutover.Plan)
	result.Change.Mutations = []keyvalue.Mutation{
		{Type: keyvalue.MutationPut, Key: postgresReplicationSeedStageRetirementKey(ref.WorkID), Value: raw},
	}
	return result, nil
}

// PrepareInterruptedPostgresReplicationSeedStageRetired stages exact positive
// absence after durable custody. Native Work and bridge ownership remain held.
func (repository *Repository) PrepareInterruptedPostgresReplicationSeedStageRetired(
	ctx context.Context,
	ref AttemptRef,
	revision int64,
	actor workexecution.Identity,
	slotAbsenceRevision, grantRevision int64,
	observed *change.PostgresReplicationSeedStageRetired,
	at time.Time,
) (PreparedInterruptedPostgresReplicationSeedStageRetirement, error) {
	var zero PreparedInterruptedPostgresReplicationSeedStageRetirement
	scope, err := repository.readInterruptedPostgresReplicationSeedStageRetirement(
		ctx,
		ref,
		revision,
		actor,
		slotAbsenceRevision,
		at,
	)
	if err != nil {
		return zero, err
	}
	history := scope.seedStageRetirement
	grant := history.Grant
	if grant.Revision == 0 || grantRevision != grant.Revision {
		return zero, invalidPostgresReplicationSeedStageRetirement()
	}
	result := PreparedInterruptedPostgresReplicationSeedStageRetirement{
		Change:        workqueue.Change{Conditions: scope.Conditions},
		Grant:         grant,
		GrantRevision: grant.Revision,
	}
	if history.RetiredRevision > 0 {
		if observed != nil && *observed != history.Retired {
			return zero, invalidPostgresReplicationSeedStageRetirement()
		}
		result.Retired, result.Evidence, result.ReplayRevision = history.Retired, history.RetiredEvidence, history.RetiredRevision
		return result, nil
	}
	if observed == nil {
		result.Absent = true
		return result, nil
	}
	if !matchesInterruptedPostgresReplicationSeedStageRetired(scope, *observed, grant, actor, at) ||
		len(scope.Conditions)+1 > scope.replicationCleanupGuardLimit() {
		return zero, invalidPostgresReplicationSeedStageRetirement()
	}
	raw, err := encode(postgresReplicationSeedStageRetiredKind, storedPostgresReplicationSeedStageRetired{
		Forward: ref, GrantEvidence: history.GrantEvidence, ExecutorRevision: scope.executorRevision, Retired: *observed, RecordedAt: at,
	})
	if err != nil {
		return zero, err
	}
	result.Retired, result.Evidence = *observed, evidence(raw, scope.Cutover.Plan)
	result.Change.Mutations = []keyvalue.Mutation{
		{Type: keyvalue.MutationPut, Key: postgresReplicationSeedStageRetiredKey(ref.WorkID), Value: raw},
	}
	return result, nil
}

func (repository *Repository) readInterruptedPostgresReplicationSeedStageRetirement(
	ctx context.Context,
	ref AttemptRef,
	revision int64,
	actor workexecution.Identity,
	slotAbsenceRevision int64,
	at time.Time,
) (InterruptedPostgresReplicationSlot, error) {
	scope, err := repository.ReadInterruptedPostgresReplicationSlot(ctx, ref, revision, actor, at)
	if err != nil {
		return scope, err
	}
	grant := scope.seedStageRetirement.Grant
	if scope.AdmittedSeed || slotAbsenceRevision <= 0 || scope.SlotAbsenceRevision != slotAbsenceRevision ||
		grant.Revision > 0 && scope.SeedStageRetiredRevision == 0 && grant.Actor != actor &&
			at.Before(grant.ExpiresAt) {
		return InterruptedPostgresReplicationSlot{}, invalidPostgresReplicationSeedStageRetirement()
	}
	return scope, nil
}

func (repository *Repository) readPostgresReplicationSeedStageRetirementHistory(
	ctx context.Context,
	ref AttemptRef,
	revision int64,
	scope InterruptedPostgresReplicationSlot,
	at time.Time,
) (postgresReplicationSeedStageRetirementHistory, error) {
	var result postgresReplicationSeedStageRetirementHistory
	grantKey, receiptKey := postgresReplicationSeedStageRetirementKey(
		ref.WorkID,
	), postgresReplicationSeedStageRetiredKey(
		ref.WorkID,
	)
	rows, err := repository.readExact(ctx, revision, grantKey, receiptKey)
	if err != nil {
		return result, err
	}
	defer keyvalue.ClearValues(rows)
	guard := []keyvalue.Condition{{Key: grantKey}, {Key: receiptKey}}
	anchor := scope.seedStageSlotAbsence()
	if row := rows[0]; row != nil {
		saved, err := decode[storedPostgresReplicationSeedStageRetirement](
			postgresReplicationSeedStageRetirementKind,
			row,
			grantKey,
			revision,
		)
		grant := change.PostgresReplicationSeedStageGrant{
			Preflight:  saved.Preflight,
			Actor:      saved.Actor,
			Revision:   row.ModRevision,
			AdmittedAt: saved.AdmittedAt,
			ExpiresAt:  saved.ExpiresAt,
			Replay:     true,
		}
		if err != nil || row.Version != 1 || saved.Forward != ref || anchor.Revision <= 0 ||
			saved.SlotAbsenceEvidence != anchor.Evidence ||
			!validBridgeRetirementActor(ref.Executor, saved.Actor, anchor.Actor) ||
			!validPostgresReplicationSlotRetirementSession(
				scope,
				saved.Actor,
				saved.ExecutorRevision,
				row.ModRevision,
			) ||
			grant.AdmittedAt.Before(anchor.RecordedAt) ||
			grant.AdmittedAt.After(at) ||
			grant.Preflight.ObservedAt.Before(anchor.ObservedAt) ||
			!grant.ExpiresAt.Equal(grant.AdmittedAt.Add(change.PostgresReplicationSeedStageRetirementWindow)) ||
			grant.Validate(scope.Forward, anchor.Revision, scope.Replacement) != nil {
			return postgresReplicationSeedStageRetirementHistory{}, invalidPostgresReplicationSeedStageRetirement()
		}
		result.Grant, result.GrantEvidence = grant, evidence(row.Value, scope.Cutover.Plan)
		guard[0].ModRevision = row.ModRevision
	}
	if row := rows[1]; row != nil {
		saved, err := decode[storedPostgresReplicationSeedStageRetired](
			postgresReplicationSeedStageRetiredKind,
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
			) || !matchesInterruptedPostgresReplicationSeedStageRetired(scope, saved.Retired, result.Grant, saved.Retired.Actor, saved.RecordedAt) {
			return postgresReplicationSeedStageRetirementHistory{}, invalidPostgresReplicationSeedStageRetirement()
		}
		result.Retired, result.RetiredRevision, result.RetiredEvidence, result.RecordedAt =
			saved.Retired, row.ModRevision, evidence(row.Value, scope.Cutover.Plan), saved.RecordedAt
		guard[1].ModRevision = row.ModRevision
	}
	result.Conditions, err = scope.joinReplicationCleanupConditions(scope.Conditions, guard)
	return result, err
}

func matchesInterruptedPostgresReplicationSeedStageRetired(
	scope InterruptedPostgresReplicationSlot,
	retired change.PostgresReplicationSeedStageRetired,
	grant change.PostgresReplicationSeedStageGrant,
	actor workexecution.Identity,
	at time.Time,
) bool {
	return validBridgeRetirementActor(scope.Forward.Executor, actor, grant.Actor) &&
		retired.Validate(grant, actor) == nil &&
		freshPostgresReplicationStandbyObservation(retired.Observed.ObservedAt, grant.AdmittedAt, at)
}

func invalidPostgresReplicationSeedStageRetirement() error {
	return conflict("PostgreSQL seed stage retirement requires exact Slot absence and one consumed stage grant")
}
