package backingchange

import (
	"context"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

const postgresReplicationSlotRecoveryObservationKind = "postgres-replication-slot-recovery-observation"

type storedPostgresReplicationSlotRecoveryObservation struct {
	Forward                   AttemptRef                                        `json:"forward"`
	Actor                     workexecution.Identity                            `json:"actor"`
	ExecutorRevision          int64                                             `json:"executor_revision"`
	VerifyCandidateRevision   int64                                             `json:"verify_candidate_revision"`
	AttachedEvidence          workexecution.Input                               `json:"attached_evidence"`
	GrantEvidence             workexecution.Input                               `json:"grant_evidence"`
	ReceiptEvidence           workexecution.Input                               `json:"receipt_evidence,omitzero"`
	SeedHelperRetiredRevision int64                                             `json:"seed_helper_retired_revision,omitempty"`
	SeedHelperRetiredEvidence workexecution.Input                               `json:"seed_helper_retired_evidence,omitzero"`
	Observation               change.PostgresReplicationSlotRecoveryObservation `json:"observation"`
	RecordedAt                time.Time                                         `json:"recorded_at"`
}

func postgresReplicationSlotRecoveryObservationKey(workID string) string {
	return StateKey(workID) + "/postgres-replication-slot-recovery-observation"
}

type PreparedInterruptedPostgresReplicationSlotObservation struct {
	Change         workqueue.Change
	Observation    change.PostgresReplicationSlotRecoveryObservation
	Evidence       workexecution.Input
	ReplayRevision int64
}

// PrepareInterruptedPostgresReplicationSlotObservation stages an immutable
// report of absence or an inactive slot. The caller joins authenticated session
// comparisons before commit or replay. It authorizes no cleanup effects.
func (repository *Repository) PrepareInterruptedPostgresReplicationSlotObservation(
	ctx context.Context,
	ref AttemptRef,
	revision int64,
	actor workexecution.Identity,
	observed change.PostgresReplicationSlotRecoveryObservation,
	at time.Time,
) (PreparedInterruptedPostgresReplicationSlotObservation, error) {
	var zero PreparedInterruptedPostgresReplicationSlotObservation
	scope, err := repository.ReadInterruptedPostgresReplicationSlot(ctx, ref, revision, actor, at)
	if err != nil {
		return zero, err
	}
	if scope.ObservationRevision > 0 {
		if observed != scope.Observation {
			return zero, invalidPostgresReplicationSlotRecovery()
		}
		return PreparedInterruptedPostgresReplicationSlotObservation{
			Change:         workqueue.Change{Conditions: scope.Conditions},
			Observation:    scope.Observation,
			Evidence:       scope.ObservationEvidence,
			ReplayRevision: scope.ObservationRevision,
		}, nil
	}
	if !matchesInterruptedPostgresReplicationSlotObservation(scope, observed, actor, at) ||
		len(scope.Conditions)+1 > scope.replicationCleanupGuardLimit() {
		return zero, invalidPostgresReplicationSlotRecovery()
	}
	raw, err := encode(postgresReplicationSlotRecoveryObservationKind, storedPostgresReplicationSlotRecoveryObservation{
		Forward: ref, Actor: actor, ExecutorRevision: scope.executorRevision, VerifyCandidateRevision: scope.VerifyCandidateRevision,
		AttachedEvidence: scope.AttachedEvidence, GrantEvidence: scope.GrantEvidence, ReceiptEvidence: scope.ReceiptEvidence,
		SeedHelperRetiredRevision: scope.SeedHelperRetiredRevision, SeedHelperRetiredEvidence: scope.SeedHelperRetiredEvidence,
		Observation: observed, RecordedAt: at,
	})
	if err != nil {
		return zero, err
	}
	return PreparedInterruptedPostgresReplicationSlotObservation{Change: workqueue.Change{Conditions: scope.Conditions,
		Mutations: []keyvalue.Mutation{
			{Type: keyvalue.MutationPut, Key: postgresReplicationSlotRecoveryObservationKey(ref.WorkID), Value: raw},
		}},
		Observation: observed, Evidence: evidence(raw, scope.Cutover.Plan)}, nil
}

func (repository *Repository) readInterruptedPostgresReplicationSlotObservation(
	ctx context.Context,
	ref AttemptRef,
	revision int64,
	scope *InterruptedPostgresReplicationSlot,
	at time.Time,
) error {
	key := postgresReplicationSlotRecoveryObservationKey(ref.WorkID)
	rows, err := repository.readExact(ctx, revision, key)
	if err != nil {
		return err
	}
	defer keyvalue.ClearValues(rows)
	if row := rows[0]; row != nil {
		saved, err := decode[storedPostgresReplicationSlotRecoveryObservation](
			postgresReplicationSlotRecoveryObservationKind,
			row,
			key,
			revision,
		)
		if err != nil || row.Version != 1 || saved.Forward != ref ||
			saved.VerifyCandidateRevision != scope.VerifyCandidateRevision ||
			!validBridgeRetirementActor(ref.Executor, scope.Replacement, saved.Actor) ||
			saved.ExecutorRevision <= max(scope.Grant.Revision, scope.ReceiptRevision) ||
			saved.ExecutorRevision >= row.ModRevision ||
			saved.ExecutorRevision > scope.executorRevision ||
			saved.Actor != scope.Replacement && row.ModRevision >= scope.executorRevision ||
			saved.AttachedEvidence != scope.AttachedEvidence ||
			saved.GrantEvidence != scope.GrantEvidence ||
			saved.ReceiptEvidence != scope.ReceiptEvidence ||
			saved.SeedHelperRetiredRevision != scope.SeedHelperRetiredRevision ||
			saved.SeedHelperRetiredEvidence != scope.SeedHelperRetiredEvidence ||
			row.ModRevision <= scope.SeedHelperRetiredRevision ||
			saved.RecordedAt.After(at) ||
			!matchesInterruptedPostgresReplicationSlotObservation(
				*scope,
				saved.Observation,
				saved.Actor,
				saved.RecordedAt,
			) {
			return invalidPostgresReplicationSlotRecovery()
		}
		scope.Observation, scope.ObservationRevision = saved.Observation, row.ModRevision
		scope.ObservationEvidence = evidence(row.Value, scope.Cutover.Plan)
		scope.observationActor, scope.observationRecordedAt = saved.Actor, saved.RecordedAt
	}
	scope.Conditions, err = scope.joinReplicationCleanupConditions(
		scope.Conditions,
		[]keyvalue.Condition{{Key: key, ModRevision: scope.ObservationRevision}},
	)
	return err
}

func matchesInterruptedPostgresReplicationSlotObservation(scope InterruptedPostgresReplicationSlot,
	observed change.PostgresReplicationSlotRecoveryObservation, actor workexecution.Identity, at time.Time,
) bool {
	if scope.ReceiptRevision > 0 && (scope.SeedHelperRetiredRevision <= scope.ReceiptRevision ||
		at.Before(scope.seedHelperRemovedRecordedAt) || observed.ObservedAt.Before(scope.seedHelperRemovedObservedAt) ||
		!validBridgeRetirementActor(scope.Forward.Executor, actor, scope.seedHelperRemovedActor)) {
		return false
	}
	return observed.Validate(scope.PostgresReplicationSlotRecovery, scope.Forward.Deadline) == nil &&
		freshPostgresReplicationStandbyObservation(observed.ObservedAt, scope.Forward.Deadline, at)
}
