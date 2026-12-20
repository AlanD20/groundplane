package backingchange

import (
	"context"
	"strconv"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

const postgresReplicationSeedRecoveryObservationKind = "postgres-replication-seed-recovery-observation"

type storedPostgresReplicationSeedRecoveryObservation struct {
	Forward                           AttemptRef                                `json:"forward"`
	Actor                             workexecution.Identity                    `json:"actor"`
	ExecutorRevision                  int64                                     `json:"executor_revision"`
	VerifyCandidateRevision           int64                                     `json:"verify_candidate_revision"`
	AttachedEvidence                  workexecution.Input                       `json:"attached_evidence"`
	SlotReceiptRevision               int64                                     `json:"slot_receipt_revision"`
	SlotReceiptEvidence               workexecution.Input                       `json:"slot_receipt_evidence"`
	LaunchEvidence                    workexecution.Input                       `json:"launch_evidence"`
	SeedReceiptRevision               int64                                     `json:"seed_receipt_revision,omitempty"`
	SeedReceiptEvidence               workexecution.Input                       `json:"seed_receipt_evidence,omitzero"`
	ProtectedSourceTLSRetiredRevision int64                                     `json:"protected_source_tls_retired_revision,omitempty"`
	ProtectedSourceTLSRetiredEvidence workexecution.Input                       `json:"protected_source_tls_retired_evidence,omitzero"`
	Observation                       change.PostgresReplicationSeedObservation `json:"observation"`
	RecordedAt                        time.Time                                 `json:"recorded_at"`
}

func postgresReplicationSeedRecoveryObservationKey(workID string, actor workexecution.Identity) string {
	return StateKey(
		workID,
	) + "/postgres-replication-seed-recovery-observation/" + actor.AgentID + "/" + strconv.FormatUint(
		actor.Generation,
		10,
	)
}

type PreparedInterruptedPostgresReplicationSeedObservation struct {
	Change         workqueue.Change
	Observation    change.PostgresReplicationSeedObservation
	Evidence       workexecution.Input
	ReplayRevision int64
}

// PrepareInterruptedPostgresReplicationSeedObservation records one lifecycle
// observation per replacement generation. It cannot grant an effect or settle
// the Work. The caller joins authenticated session conditions before commit.
func (repository *Repository) PrepareInterruptedPostgresReplicationSeedObservation(
	ctx context.Context,
	ref AttemptRef,
	revision int64,
	actor workexecution.Identity,
	observed change.PostgresReplicationSeedObservation,
	at time.Time,
) (PreparedInterruptedPostgresReplicationSeedObservation, error) {
	var zero PreparedInterruptedPostgresReplicationSeedObservation
	scope, err := repository.ReadInterruptedPostgresReplicationSeed(ctx, ref, revision, actor, at)
	if err != nil {
		return zero, err
	}
	if scope.ObservationRevision > 0 {
		if !scope.Observation.Equal(observed) {
			return zero, invalidPostgresReplicationSeedRecovery()
		}
		return PreparedInterruptedPostgresReplicationSeedObservation{
			Change:         workqueue.Change{Conditions: scope.Conditions},
			Observation:    scope.Observation,
			Evidence:       scope.ObservationEvidence,
			ReplayRevision: scope.ObservationRevision,
		}, nil
	}
	if scope.StopClaimed || scope.RemovalClaimed ||
		!matchesInterruptedPostgresReplicationSeedObservation(scope, observed, at) ||
		len(scope.Conditions)+1 > scope.replicationCleanupGuardLimit() {
		return zero, invalidPostgresReplicationSeedRecovery()
	}
	raw, err := encode(postgresReplicationSeedRecoveryObservationKind, storedPostgresReplicationSeedRecoveryObservation{
		Forward: ref, Actor: actor, ExecutorRevision: scope.executorRevision, VerifyCandidateRevision: scope.VerifyCandidateRevision,
		AttachedEvidence: scope.AttachedEvidence, SlotReceiptRevision: scope.ReceiptRevision, SlotReceiptEvidence: scope.ReceiptEvidence,
		LaunchEvidence: scope.LaunchEvidence, SeedReceiptRevision: scope.SeedReceiptRevision, SeedReceiptEvidence: scope.SeedReceiptEvidence,
		ProtectedSourceTLSRetiredRevision: scope.ProtectedSourceTLSRetiredRevision, ProtectedSourceTLSRetiredEvidence: scope.ProtectedSourceTLSRetiredEvidence,
		Observation: observed, RecordedAt: at,
	})
	if err != nil {
		return zero, err
	}
	key := postgresReplicationSeedRecoveryObservationKey(ref.WorkID, actor)
	return PreparedInterruptedPostgresReplicationSeedObservation{Change: workqueue.Change{Conditions: scope.Conditions,
		Mutations: []keyvalue.Mutation{{Type: keyvalue.MutationPut, Key: key, Value: raw}}},
		Observation: observed, Evidence: evidence(raw, scope.Cutover.Plan)}, nil
}

func (repository *Repository) readInterruptedPostgresReplicationSeedObservation(
	ctx context.Context,
	ref AttemptRef,
	revision int64,
	scope *InterruptedPostgresReplicationSeed,
	at time.Time,
) error {
	key := postgresReplicationSeedRecoveryObservationKey(ref.WorkID, scope.Replacement)
	rows, err := repository.readExact(ctx, revision, key)
	if err != nil {
		return err
	}
	defer keyvalue.ClearValues(rows)
	if row := rows[0]; row != nil {
		saved, err := openInterruptedPostgresReplicationSeedObservation(
			ref,
			revision,
			*scope,
			scope.Replacement,
			row,
			at,
		)
		if err != nil {
			return err
		}
		scope.Observation, scope.ObservationRevision = saved.Observation, row.ModRevision
		scope.ObservationEvidence = evidence(row.Value, scope.Cutover.Plan)
		scope.ObservationRecordedAt = saved.RecordedAt
	}
	scope.Conditions, err = scope.joinReplicationCleanupConditions(
		scope.Conditions,
		[]keyvalue.Condition{{Key: key, ModRevision: scope.ObservationRevision}},
	)
	return err
}

func openInterruptedPostgresReplicationSeedObservation(
	ref AttemptRef,
	revision int64,
	scope InterruptedPostgresReplicationSeed,
	actor workexecution.Identity,
	row *keyvalue.KeyValue,
	at time.Time,
) (storedPostgresReplicationSeedRecoveryObservation, error) {
	key := postgresReplicationSeedRecoveryObservationKey(ref.WorkID, actor)
	saved, err := decode[storedPostgresReplicationSeedRecoveryObservation](
		postgresReplicationSeedRecoveryObservationKind,
		row,
		key,
		revision,
	)
	if err != nil || row.Version != 1 || saved.Forward != ref || saved.Actor != actor ||
		!validBridgeRetirementActor(ref.Executor, scope.Replacement, actor) ||
		saved.ExecutorRevision <= max(scope.LaunchRevision, scope.SeedReceiptRevision) ||
		!validPostgresReplicationSlotRetirementSession(
			scope.InterruptedPostgresReplicationSlot,
			actor,
			saved.ExecutorRevision,
			row.ModRevision,
		) ||
		saved.VerifyCandidateRevision != scope.VerifyCandidateRevision || saved.AttachedEvidence != scope.AttachedEvidence ||
		saved.SlotReceiptRevision != scope.ReceiptRevision || saved.SlotReceiptEvidence != scope.ReceiptEvidence ||
		saved.LaunchEvidence != scope.LaunchEvidence || saved.SeedReceiptRevision != scope.SeedReceiptRevision ||
		saved.ProtectedSourceTLSRetiredRevision != scope.ProtectedSourceTLSRetiredRevision ||
		saved.ProtectedSourceTLSRetiredEvidence != scope.ProtectedSourceTLSRetiredEvidence ||
		row.ModRevision <= scope.ProtectedSourceTLSRetiredRevision ||
		saved.SeedReceiptEvidence != scope.SeedReceiptEvidence || saved.RecordedAt.After(at) ||
		!matchesInterruptedPostgresReplicationSeedObservation(scope, saved.Observation, saved.RecordedAt) {
		return storedPostgresReplicationSeedRecoveryObservation{}, invalidPostgresReplicationSeedRecovery()
	}
	return saved, nil
}

func matchesInterruptedPostgresReplicationSeedObservation(scope InterruptedPostgresReplicationSeed,
	observed change.PostgresReplicationSeedObservation, at time.Time,
) bool {
	if observed.Validate(scope.Forward, scope.Launch, scope.LaunchRevision) != nil ||
		!freshPostgresReplicationStandbyObservation(observed.ObservedAt, scope.Forward.Deadline, at) ||
		observed.ObservedAt.Before(scope.protectedSourceTLSRetiredRecordedAt) ||
		!observed.StartedAt.IsZero() && !observed.StartedAt.After(scope.LaunchRecordedAt) {
		return false
	}
	if scope.SeedReceiptRevision == 0 || observed.State == change.PostgresReplicationSeedAbsent {
		return true
	}
	return observed.State == change.PostgresReplicationSeedExited && *observed.ExitCode == 0 &&
		observed.StartedAt.Equal(
			scope.SeedReceipt.StartedAt,
		) && !observed.FinishedAt.After(scope.SeedReceipt.ObservedAt)
}
