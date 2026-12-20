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
	postgresReplicationAdmittedSeedStageKind        = "postgres-replication-admitted-seed-stage"
	postgresReplicationAdmittedSeedStageRetiredKind = "postgres-replication-admitted-seed-stage-retired"
)

type storedPostgresReplicationAdmittedSeedStage struct {
	Forward               AttemptRef                                             `json:"forward"`
	LaunchEvidence        workexecution.Input                                    `json:"launch_evidence"`
	HelperRemovedEvidence workexecution.Input                                    `json:"helper_removed_evidence"`
	SlotAbsenceEvidence   workexecution.Input                                    `json:"slot_absence_evidence"`
	ExecutorRevision      int64                                                  `json:"executor_revision"`
	Observation           change.PostgresReplicationAdmittedSeedStageObservation `json:"observation"`
	Actor                 workexecution.Identity                                 `json:"actor"`
	AdmittedAt            time.Time                                              `json:"admitted_at"`
	ExpiresAt             time.Time                                              `json:"expires_at"`
}

type storedPostgresReplicationAdmittedSeedStageRetired struct {
	Forward          AttemptRef                                         `json:"forward"`
	GrantEvidence    workexecution.Input                                `json:"grant_evidence"`
	ExecutorRevision int64                                              `json:"executor_revision"`
	Retired          change.PostgresReplicationAdmittedSeedStageRetired `json:"retired"`
	RecordedAt       time.Time                                          `json:"recorded_at"`
}

type InterruptedPostgresReplicationAdmittedSeedStage struct {
	InterruptedPostgresReplicationSeed
	Grant             change.PostgresReplicationAdmittedSeedStageGrant
	GrantEvidence     workexecution.Input
	Retired           change.PostgresReplicationAdmittedSeedStageRetired
	RetiredRevision   int64
	RetiredEvidence   workexecution.Input
	retiredRecordedAt time.Time
}

type PreparedInterruptedPostgresReplicationAdmittedSeedStage struct {
	Change         workqueue.Change
	Grant          change.PostgresReplicationAdmittedSeedStageGrant
	GrantEvidence  workexecution.Input
	ReplayRevision int64
	Absent         bool
}

type PreparedInterruptedPostgresReplicationAdmittedSeedStageRetired struct {
	Change         workqueue.Change
	Retired        change.PostgresReplicationAdmittedSeedStageRetired
	Evidence       workexecution.Input
	ReplayRevision int64
}

func postgresReplicationAdmittedSeedStageKey(workID string) string {
	return StateKey(workID) + "/postgres-replication-admitted-seed-stage"
}

func postgresReplicationAdmittedSeedStageRetiredKey(workID string) string {
	return StateKey(workID) + "/postgres-replication-admitted-seed-stage-retired"
}

// ReadInterruptedPostgresReplicationAdmittedSeedStage binds the exact retired
// helper and absent Slot to the original admitted Seed launch. It admits no effect.
func (repository *Repository) ReadInterruptedPostgresReplicationAdmittedSeedStage(ctx context.Context,
	ref AttemptRef, revision int64, actor workexecution.Identity, at time.Time,
) (InterruptedPostgresReplicationAdmittedSeedStage, error) {
	var zero InterruptedPostgresReplicationAdmittedSeedStage
	loaded, interrupted, err := repository.interruptedPostgresReplicationSlotContext(ctx, ref, revision, actor, at)
	if err != nil {
		return zero, err
	}
	scope, selected, err := repository.readPostgresReplicationSlotAfterProtectedSourceTLS(
		ctx,
		ref,
		loaded,
		interrupted,
		at,
		postgresReplicationProtectedRecoveryAdmittedSeedStage,
	)
	if !selected && err == nil {
		scope, err = repository.readPostgresReplicationSlotAfterAdmittedSeed(
			ctx,
			ref,
			loaded,
			actor,
			loaded.view.ExecutorRevision,
			at,
			false,
		)
	}
	if err != nil {
		return zero, err
	}
	if scope.SlotAbsenceRevision == 0 || scope.Grant.Revision > 0 && scope.RetiredRevision == 0 &&
		scope.Grant.Actor != actor && at.Before(scope.Grant.ExpiresAt) {
		return zero, invalidPostgresReplicationAdmittedSeedStage()
	}
	scope.Conditions, err = scope.joinReplicationCleanupConditions(interrupted.Conditions, scope.Conditions)
	scope.Binding.Conditions = scope.Conditions
	return scope, err
}

// PrepareInterruptedPostgresReplicationAdmittedSeedStage records a one-use
// retirement, or returns the exact existing grant to resume the same retirement.
func (repository *Repository) PrepareInterruptedPostgresReplicationAdmittedSeedStage(
	ctx context.Context,
	ref AttemptRef,
	revision int64,
	actor workexecution.Identity,
	before *change.PostgresReplicationAdmittedSeedStageObservation,
	at time.Time,
) (PreparedInterruptedPostgresReplicationAdmittedSeedStage, error) {
	var zero PreparedInterruptedPostgresReplicationAdmittedSeedStage
	scope, err := repository.ReadInterruptedPostgresReplicationAdmittedSeedStage(ctx, ref, revision, actor, at)
	if err != nil {
		return zero, err
	}
	result := PreparedInterruptedPostgresReplicationAdmittedSeedStage{
		Change: workqueue.Change{Conditions: scope.Conditions},
	}
	if scope.Grant.Revision > 0 {
		if before != nil && *before != scope.Grant.Observation {
			return zero, invalidPostgresReplicationAdmittedSeedStage()
		}
		result.Grant, result.GrantEvidence, result.ReplayRevision = scope.Grant, scope.GrantEvidence, scope.Grant.Revision
		return result, nil
	}
	if before == nil {
		result.Absent = true
		return result, nil
	}
	grant := change.PostgresReplicationAdmittedSeedStageGrant{Observation: *before, Actor: actor, AdmittedAt: at,
		ExpiresAt: at.Add(change.PostgresReplicationAdmittedSeedStageRetirementWindow)}
	prospective := grant
	prospective.Revision = revision + 1
	if !matchesAdmittedSeedStageGrant(scope, prospective, actor, at) ||
		len(scope.Conditions)+1 > scope.replicationCleanupGuardLimit() {
		return zero, invalidPostgresReplicationAdmittedSeedStage()
	}
	raw, err := encode(postgresReplicationAdmittedSeedStageKind, storedPostgresReplicationAdmittedSeedStage{
		Forward: ref, LaunchEvidence: scope.LaunchEvidence, HelperRemovedEvidence: scope.SeedHelperRetiredEvidence,
		SlotAbsenceEvidence: scope.SlotAbsenceEvidence, ExecutorRevision: scope.executorRevision,
		Observation: *before, Actor: actor, AdmittedAt: at, ExpiresAt: grant.ExpiresAt,
	})
	if err != nil {
		return zero, err
	}
	result.Grant, result.GrantEvidence = grant, evidence(raw, scope.Cutover.Plan)
	result.Change.Mutations = []keyvalue.Mutation{
		{Type: keyvalue.MutationPut, Key: postgresReplicationAdmittedSeedStageKey(ref.WorkID), Value: raw},
	}
	return result, nil
}

// PrepareInterruptedPostgresReplicationAdmittedSeedStageRetired records exact
// positive absence after the Agent finishes the admitted stage retirement.
func (repository *Repository) PrepareInterruptedPostgresReplicationAdmittedSeedStageRetired(
	ctx context.Context,
	ref AttemptRef,
	revision int64,
	actor workexecution.Identity,
	retired change.PostgresReplicationAdmittedSeedStageRetired,
	at time.Time,
) (PreparedInterruptedPostgresReplicationAdmittedSeedStageRetired, error) {
	var zero PreparedInterruptedPostgresReplicationAdmittedSeedStageRetired
	scope, err := repository.ReadInterruptedPostgresReplicationAdmittedSeedStage(ctx, ref, revision, actor, at)
	if err != nil {
		return zero, err
	}
	result := PreparedInterruptedPostgresReplicationAdmittedSeedStageRetired{
		Change: workqueue.Change{Conditions: scope.Conditions},
	}
	if scope.RetiredRevision > 0 {
		if retired != scope.Retired {
			return zero, invalidPostgresReplicationAdmittedSeedStage()
		}
		result.Retired, result.Evidence, result.ReplayRevision = scope.Retired, scope.RetiredEvidence, scope.RetiredRevision
		return result, nil
	}
	if !matchesAdmittedSeedStageRetired(scope, retired, actor, at) ||
		len(scope.Conditions)+1 > scope.replicationCleanupGuardLimit() {
		return zero, invalidPostgresReplicationAdmittedSeedStage()
	}
	raw, err := encode(
		postgresReplicationAdmittedSeedStageRetiredKind,
		storedPostgresReplicationAdmittedSeedStageRetired{
			Forward: ref, GrantEvidence: scope.GrantEvidence, ExecutorRevision: scope.executorRevision, Retired: retired, RecordedAt: at,
		},
	)
	if err != nil {
		return zero, err
	}
	result.Retired, result.Evidence = retired, evidence(raw, scope.Cutover.Plan)
	result.Change.Mutations = []keyvalue.Mutation{
		{Type: keyvalue.MutationPut, Key: postgresReplicationAdmittedSeedStageRetiredKey(ref.WorkID), Value: raw},
	}
	return result, nil
}

func matchesAdmittedSeedStageGrant(scope InterruptedPostgresReplicationAdmittedSeedStage,
	grant change.PostgresReplicationAdmittedSeedStageGrant, actor workexecution.Identity, at time.Time,
) bool {
	slot := scope.seedStageSlotAbsence()
	return grant.Validate(
		scope.Forward,
		scope.Launch,
		scope.LaunchRevision,
		scope.SeedHelperRetiredRevision,
		slot.Revision,
		actor,
	) == nil &&
		grant.Observation.OperationStorage != scope.Binding.Source.Storage &&
		validBridgeRetirementActor(scope.Forward.Executor, grant.Actor, slot.Actor) &&
		!grant.AdmittedAt.Before(slot.RecordedAt) &&
		!grant.AdmittedAt.After(at) &&
		grant.ExpiresAt.Equal(grant.AdmittedAt.Add(change.PostgresReplicationAdmittedSeedStageRetirementWindow)) &&
		freshPostgresReplicationStandbyObservation(grant.Observation.ObservedAt, slot.ObservedAt, grant.AdmittedAt)
}

func matchesAdmittedSeedStageRetired(scope InterruptedPostgresReplicationAdmittedSeedStage,
	retired change.PostgresReplicationAdmittedSeedStageRetired, actor workexecution.Identity, at time.Time,
) bool {
	return scope.Grant.Revision > 0 && validBridgeRetirementActor(scope.Forward.Executor, actor, scope.Grant.Actor) &&
		retired.Validate(scope.Grant, actor) == nil &&
		freshPostgresReplicationStandbyObservation(retired.ObservedAt, scope.Grant.AdmittedAt, at)
}

func invalidPostgresReplicationAdmittedSeedStage() error {
	return conflict(
		"PostgreSQL admitted seed stage retirement requires exact helper and Slot absence and one consumed stage grant",
	)
}
