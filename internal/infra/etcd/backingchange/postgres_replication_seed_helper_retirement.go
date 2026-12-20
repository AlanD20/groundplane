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
	postgresReplicationSeedHelperRetirementKind = "postgres-replication-seed-helper-retirement"
	postgresReplicationSeedHelperRetiredKind    = "postgres-replication-seed-helper-retired"
)

type storedPostgresReplicationSeedHelperRetirement struct {
	Forward             AttemptRef                                    `json:"forward"`
	SlotReceiptEvidence workexecution.Input                           `json:"slot_receipt_evidence"`
	ExecutorRevision    int64                                         `json:"executor_revision"`
	Preflight           change.PostgresReplicationSeedHelperPreflight `json:"preflight"`
	Actor               workexecution.Identity                        `json:"actor"`
	AdmittedAt          time.Time                                     `json:"admitted_at"`
	ExpiresAt           time.Time                                     `json:"expires_at"`
}

type storedPostgresReplicationSeedHelperRetired struct {
	Forward          AttemptRef                                  `json:"forward"`
	GrantEvidence    workexecution.Input                         `json:"grant_evidence"`
	ExecutorRevision int64                                       `json:"executor_revision"`
	Retired          change.PostgresReplicationSeedHelperRetired `json:"retired"`
	RecordedAt       time.Time                                   `json:"recorded_at"`
}

func postgresReplicationSeedHelperRetirementKey(workID string) string {
	return StateKey(workID) + "/postgres-replication-seed-helper-retirement"
}

func postgresReplicationSeedHelperRetiredKey(workID string) string {
	return StateKey(workID) + "/postgres-replication-seed-helper-retired"
}

type PreparedInterruptedPostgresReplicationSeedHelperRetirement struct {
	Change         workqueue.Change
	Grant          change.PostgresReplicationSeedHelperGrant
	GrantRevision  int64
	Retired        change.PostgresReplicationSeedHelperRetired
	Evidence       workexecution.Input
	ReplayRevision int64
	Absent         bool
}

type postgresReplicationSeedHelperRetirementHistory struct {
	Grant           change.PostgresReplicationSeedHelperGrant
	GrantEvidence   workexecution.Input
	Retired         change.PostgresReplicationSeedHelperRetired
	RetiredRevision int64
	RetiredEvidence workexecution.Input
	RecordedAt      time.Time
	Conditions      []keyvalue.Condition
}

// PrepareInterruptedPostgresReplicationSeedHelperRetirement authorizes one
// removal of an exact, never-started helper, or verifies a prior absence.
// The caller joins authenticated session conditions before committing or replay.
func (repository *Repository) PrepareInterruptedPostgresReplicationSeedHelperRetirement(
	ctx context.Context,
	ref AttemptRef,
	revision int64,
	actor workexecution.Identity,
	slotReceiptRevision int64,
	preflight *change.PostgresReplicationSeedHelperPreflight,
	at time.Time,
) (PreparedInterruptedPostgresReplicationSeedHelperRetirement, error) {
	var zero PreparedInterruptedPostgresReplicationSeedHelperRetirement
	scope, err := repository.readInterruptedPostgresReplicationSeedHelperRetirement(
		ctx,
		ref,
		revision,
		actor,
		slotReceiptRevision,
		at,
	)
	if err != nil {
		return zero, err
	}
	history := scope.seedHelperRetirement
	result := PreparedInterruptedPostgresReplicationSeedHelperRetirement{
		Change: workqueue.Change{Conditions: scope.Conditions},
	}
	if history.Grant.Revision > 0 {
		if preflight != nil && *preflight != history.Grant.Preflight {
			return zero, invalidPostgresReplicationSeedHelperRetirement()
		}
		result.Grant, result.GrantRevision, result.ReplayRevision = history.Grant, history.Grant.Revision, history.Grant.Revision
		result.Evidence = history.GrantEvidence
		return result, nil
	}
	if preflight == nil {
		result.Absent = true
		return result, nil
	}
	grant := change.PostgresReplicationSeedHelperGrant{Preflight: *preflight, Actor: actor, AdmittedAt: at,
		ExpiresAt: at.Add(change.PostgresReplicationSeedHelperRetirementWindow)}
	if scope.ObservationRevision != 0 ||
		!validInterruptedPostgresReplicationSeedHelperPreflight(ref, scope, *preflight, at) ||
		len(scope.Conditions)+1 > scope.replicationCleanupGuardLimit() {
		return zero, invalidPostgresReplicationSeedHelperRetirement()
	}
	raw, err := encode(postgresReplicationSeedHelperRetirementKind, storedPostgresReplicationSeedHelperRetirement{
		Forward: ref, SlotReceiptEvidence: scope.ReceiptEvidence, ExecutorRevision: scope.executorRevision,
		Preflight: *preflight, Actor: actor, AdmittedAt: at, ExpiresAt: grant.ExpiresAt,
	})
	if err != nil {
		return zero, err
	}
	result.Grant, result.Evidence = grant, evidence(raw, scope.Cutover.Plan)
	result.Change.Mutations = []keyvalue.Mutation{
		{Type: keyvalue.MutationPut, Key: postgresReplicationSeedHelperRetirementKey(ref.WorkID), Value: raw},
	}
	return result, nil
}

// PrepareInterruptedPostgresReplicationSeedHelperRetired records positive
// absence before Slot recovery can inspect or remove the physical Slot.
func (repository *Repository) PrepareInterruptedPostgresReplicationSeedHelperRetired(
	ctx context.Context,
	ref AttemptRef,
	revision int64,
	actor workexecution.Identity,
	slotReceiptRevision, grantRevision int64,
	observed *change.PostgresReplicationSeedHelperRetired,
	at time.Time,
) (PreparedInterruptedPostgresReplicationSeedHelperRetirement, error) {
	var zero PreparedInterruptedPostgresReplicationSeedHelperRetirement
	scope, err := repository.readInterruptedPostgresReplicationSeedHelperRetirement(
		ctx,
		ref,
		revision,
		actor,
		slotReceiptRevision,
		at,
	)
	if err != nil {
		return zero, err
	}
	history := scope.seedHelperRetirement
	grant := history.Grant
	if grant.Revision == 0 || grantRevision != grant.Revision {
		return zero, invalidPostgresReplicationSeedHelperRetirement()
	}
	result := PreparedInterruptedPostgresReplicationSeedHelperRetirement{
		Change:        workqueue.Change{Conditions: scope.Conditions},
		Grant:         grant,
		GrantRevision: grant.Revision,
	}
	if history.RetiredRevision > 0 {
		if observed != nil && *observed != history.Retired {
			return zero, invalidPostgresReplicationSeedHelperRetirement()
		}
		result.Retired, result.Evidence, result.ReplayRevision = history.Retired, history.RetiredEvidence, history.RetiredRevision
		return result, nil
	}
	if observed == nil {
		result.Absent = true
		return result, nil
	}
	if !matchesInterruptedPostgresReplicationSeedHelperRetired(scope, *observed, grant, actor, at) ||
		len(scope.Conditions)+1 > scope.replicationCleanupGuardLimit() {
		return zero, invalidPostgresReplicationSeedHelperRetirement()
	}
	raw, err := encode(postgresReplicationSeedHelperRetiredKind, storedPostgresReplicationSeedHelperRetired{
		Forward: ref, GrantEvidence: history.GrantEvidence, ExecutorRevision: scope.executorRevision, Retired: *observed, RecordedAt: at,
	})
	if err != nil {
		return zero, err
	}
	result.Retired, result.Evidence = *observed, evidence(raw, scope.Cutover.Plan)
	result.Change.Mutations = []keyvalue.Mutation{
		{Type: keyvalue.MutationPut, Key: postgresReplicationSeedHelperRetiredKey(ref.WorkID), Value: raw},
	}
	return result, nil
}

func (repository *Repository) readInterruptedPostgresReplicationSeedHelperRetirement(
	ctx context.Context,
	ref AttemptRef,
	revision int64,
	actor workexecution.Identity,
	slotReceiptRevision int64,
	at time.Time,
) (InterruptedPostgresReplicationSlot, error) {
	scope, err := repository.ReadInterruptedPostgresReplicationSlot(ctx, ref, revision, actor, at)
	if err != nil {
		return scope, err
	}
	grant := scope.seedHelperRetirement.Grant
	if scope.AdmittedSeed || slotReceiptRevision <= 0 || scope.ReceiptRevision != slotReceiptRevision ||
		grant.Revision > 0 && scope.SeedHelperRetiredRevision == 0 && grant.Actor != actor &&
			at.Before(grant.ExpiresAt) {
		return InterruptedPostgresReplicationSlot{}, invalidPostgresReplicationSeedHelperRetirement()
	}
	return scope, nil
}

func (repository *Repository) readPostgresReplicationSeedHelperRetirementHistory(
	ctx context.Context,
	ref AttemptRef,
	revision int64,
	scope InterruptedPostgresReplicationSlot,
	at time.Time,
) (postgresReplicationSeedHelperRetirementHistory, error) {
	var result postgresReplicationSeedHelperRetirementHistory
	grantKey, receiptKey := postgresReplicationSeedHelperRetirementKey(
		ref.WorkID,
	), postgresReplicationSeedHelperRetiredKey(
		ref.WorkID,
	)
	rows, err := repository.readExact(ctx, revision, grantKey, receiptKey)
	if err != nil {
		return result, err
	}
	defer keyvalue.ClearValues(rows)
	guard := []keyvalue.Condition{{Key: grantKey}, {Key: receiptKey}}
	if row := rows[0]; row != nil {
		saved, err := decode[storedPostgresReplicationSeedHelperRetirement](
			postgresReplicationSeedHelperRetirementKind,
			row,
			grantKey,
			revision,
		)
		grant := change.PostgresReplicationSeedHelperGrant{
			Preflight:  saved.Preflight,
			Actor:      saved.Actor,
			Revision:   row.ModRevision,
			AdmittedAt: saved.AdmittedAt,
			ExpiresAt:  saved.ExpiresAt,
			Replay:     true,
		}
		if err != nil || row.Version != 1 || saved.Forward != ref || scope.ReceiptRevision <= 0 ||
			saved.SlotReceiptEvidence != scope.ReceiptEvidence ||
			!validPostgresReplicationSlotRetirementSession(
				scope,
				saved.Actor,
				saved.ExecutorRevision,
				row.ModRevision,
			) ||
			grant.AdmittedAt.After(at) ||
			!grant.ExpiresAt.Equal(grant.AdmittedAt.Add(change.PostgresReplicationSeedHelperRetirementWindow)) ||
			grant.Validate(
				scope.Forward,
				scope.Receipt,
				scope.ReceiptRevision,
				scope.ReceiptEvidence,
				scope.Replacement,
			) != nil ||
			!validInterruptedPostgresReplicationSeedHelperPreflight(ref, scope, grant.Preflight, grant.AdmittedAt) {
			return postgresReplicationSeedHelperRetirementHistory{}, invalidPostgresReplicationSeedHelperRetirement()
		}
		result.Grant, result.GrantEvidence = grant, evidence(row.Value, scope.Cutover.Plan)
		guard[0].ModRevision = row.ModRevision
	}
	if row := rows[1]; row != nil {
		saved, err := decode[storedPostgresReplicationSeedHelperRetired](
			postgresReplicationSeedHelperRetiredKind,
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
			) || !matchesInterruptedPostgresReplicationSeedHelperRetired(scope, saved.Retired, result.Grant, saved.Retired.Actor, saved.RecordedAt) {
			return postgresReplicationSeedHelperRetirementHistory{}, invalidPostgresReplicationSeedHelperRetirement()
		}
		result.Retired, result.RetiredRevision, result.RetiredEvidence, result.RecordedAt =
			saved.Retired, row.ModRevision, evidence(row.Value, scope.Cutover.Plan), saved.RecordedAt
		guard[1].ModRevision = row.ModRevision
	}
	result.Conditions, err = scope.joinReplicationCleanupConditions(scope.Conditions, guard)
	return result, err
}

func validInterruptedPostgresReplicationSeedHelperPreflight(ref AttemptRef, scope InterruptedPostgresReplicationSlot,
	before change.PostgresReplicationSeedHelperPreflight, at time.Time,
) bool {
	if before.Validate(scope.Forward, scope.Receipt, scope.ReceiptRevision, scope.ReceiptEvidence) != nil ||
		!freshPostgresReplicationStandbyObservation(before.ObservedAt, scope.Forward.Deadline, at) ||
		at.Sub(before.ObservedAt) > change.PostgresReplicationSeedHelperRetirementWindow {
		return false
	}
	if before.Helper == (change.PostgresReplicationSeedLaunch{}) {
		return true
	}
	return validPostgresReplicationSeedLaunch(ref, before.Helper, scope.seedBinding(), before.ObservedAt)
}

func matchesInterruptedPostgresReplicationSeedHelperRetired(
	scope InterruptedPostgresReplicationSlot,
	retired change.PostgresReplicationSeedHelperRetired,
	grant change.PostgresReplicationSeedHelperGrant,
	actor workexecution.Identity,
	at time.Time,
) bool {
	return validBridgeRetirementActor(scope.Forward.Executor, actor, grant.Actor) &&
		retired.Validate(grant, actor) == nil &&
		freshPostgresReplicationStandbyObservation(retired.ObservedAt, grant.AdmittedAt, at)
}

func invalidPostgresReplicationSeedHelperRetirement() error {
	return conflict(
		"PostgreSQL seed helper retirement requires an exact Slot receipt, unused seed launch and one consumed grant",
	)
}
