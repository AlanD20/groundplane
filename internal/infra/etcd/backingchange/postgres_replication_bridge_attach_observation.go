package backingchange

import (
	"context"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

const postgresReplicationBridgeAttachObservationKind = "postgres-replication-bridge-attach-observation"

type storedPostgresReplicationBridgeAttachObservation struct {
	Forward                 AttemptRef                                        `json:"forward"`
	Actor                   workexecution.Identity                            `json:"actor"`
	ExecutorRevision        int64                                             `json:"executor_revision"`
	VerifyCandidateRevision int64                                             `json:"verify_candidate_revision"`
	CreatedEvidence         workexecution.Input                               `json:"created_evidence"`
	AttachedEvidence        workexecution.Input                               `json:"attached_evidence,omitzero"`
	SeedPredecessor         postgresReplicationBridgeSeedPredecessor          `json:"seed_predecessor,omitzero"`
	Observation             change.PostgresReplicationBridgeAttachObservation `json:"observation"`
	RecordedAt              time.Time                                         `json:"recorded_at"`
}

func postgresReplicationBridgeAttachObservationKey(workID string) string {
	return StateKey(workID) + "/postgres-replication-bridge-attach-observation"
}

type PreparedPostgresReplicationBridgeAttachObservation struct {
	Change         workqueue.Change
	Observation    change.PostgresReplicationBridgeAttachObservation
	Evidence       workexecution.Input
	ReplayRevision int64
}

// PrepareInterruptedPostgresReplicationBridgeAttachObservation stages one
// replacement observation. The caller must join its authenticated session
// compares before committing or acknowledging an exact replay.
func (repository *Repository) PrepareInterruptedPostgresReplicationBridgeAttachObservation(
	ctx context.Context,
	ref AttemptRef,
	revision int64,
	actor workexecution.Identity,
	observed change.PostgresReplicationBridgeAttachObservation,
	at time.Time,
) (PreparedPostgresReplicationBridgeAttachObservation, error) {
	var zero PreparedPostgresReplicationBridgeAttachObservation
	scope, err := repository.ReadInterruptedPostgresReplicationBridgeAttach(ctx, ref, revision, actor, at)
	if err != nil {
		return zero, err
	}
	if scope.ObservationRevision > 0 {
		if scope.Observation != observed {
			return zero, invalidPostgresReplicationBridgeAttachRecovery()
		}
		return PreparedPostgresReplicationBridgeAttachObservation{
			Change:         workqueue.Change{Conditions: scope.Conditions},
			Observation:    scope.Observation,
			Evidence:       scope.ObservationEvidence,
			ReplayRevision: scope.ObservationRevision,
		}, nil
	}
	if !matchesInterruptedPostgresBridgeAttachObservation(scope, observed, actor, at) ||
		len(scope.Conditions)+1 > scope.replicationCleanupGuardLimit() {
		return zero, invalidPostgresReplicationBridgeAttachRecovery()
	}
	raw, err := encode(postgresReplicationBridgeAttachObservationKind, storedPostgresReplicationBridgeAttachObservation{
		Forward: ref, Actor: actor, ExecutorRevision: scope.executorRevision, VerifyCandidateRevision: scope.VerifyCandidateRevision,
		CreatedEvidence: scope.createdEvidence, AttachedEvidence: scope.AttachedEvidence,
		SeedPredecessor: scope.seedPredecessor, Observation: observed, RecordedAt: at,
	})
	if err != nil {
		return zero, err
	}
	return PreparedPostgresReplicationBridgeAttachObservation{Change: workqueue.Change{Conditions: scope.Conditions,
		Mutations: []keyvalue.Mutation{
			{Type: keyvalue.MutationPut, Key: postgresReplicationBridgeAttachObservationKey(ref.WorkID), Value: raw},
		}},
		Observation: observed, Evidence: evidence(raw, scope.Created.Scope)}, nil
}

func (repository *Repository) readInterruptedPostgresBridgeAttachObservation(
	ctx context.Context,
	ref AttemptRef,
	revision int64,
	scope *PostgresReplicationBridgeAttachRecovery,
	at time.Time,
) error {
	key := postgresReplicationBridgeAttachObservationKey(ref.WorkID)
	rows, err := repository.readExact(ctx, revision, key)
	if err != nil {
		return err
	}
	defer keyvalue.ClearValues(rows)
	if row := rows[0]; row != nil {
		saved, err := openInterruptedPostgresBridgeAttachObservation(ref, revision, *scope, row, at)
		if err != nil {
			return err
		}
		scope.Observation, scope.ObservationRevision = saved.Observation, row.ModRevision
		scope.ObservationEvidence = evidence(row.Value, scope.Created.Scope)
		scope.observationActor, scope.observationStoredAt = saved.Actor, saved.RecordedAt
	}
	scope.Conditions, err = scope.joinReplicationCleanupConditions(
		scope.Conditions,
		[]keyvalue.Condition{{Key: key, ModRevision: scope.ObservationRevision}},
	)
	return err
}

func openInterruptedPostgresBridgeAttachObservation(
	ref AttemptRef,
	revision int64,
	scope PostgresReplicationBridgeAttachRecovery,
	row *keyvalue.KeyValue,
	at time.Time,
) (storedPostgresReplicationBridgeAttachObservation, error) {
	key := postgresReplicationBridgeAttachObservationKey(ref.WorkID)
	saved, err := decode[storedPostgresReplicationBridgeAttachObservation](
		postgresReplicationBridgeAttachObservationKind,
		row,
		key,
		revision,
	)
	if err != nil || row.Version != 1 || saved.Forward != ref ||
		saved.VerifyCandidateRevision != scope.VerifyCandidateRevision ||
		!validBridgeRetirementActor(ref.Executor, scope.Replacement, saved.Actor) ||
		saved.ExecutorRevision <= scope.Attach.Revision ||
		saved.ExecutorRevision <= scope.AttachedRevision ||
		saved.ExecutorRevision >= row.ModRevision ||
		saved.ExecutorRevision > scope.executorRevision ||
		saved.Actor != scope.Replacement && row.ModRevision >= scope.executorRevision ||
		saved.CreatedEvidence != scope.createdEvidence ||
		saved.AttachedEvidence != scope.AttachedEvidence ||
		saved.SeedPredecessor != scope.seedPredecessor ||
		row.ModRevision <= scope.seedPredecessor.SeedStageRetiredRevision ||
		saved.RecordedAt.After(at) ||
		!matchesInterruptedPostgresBridgeAttachObservation(scope, saved.Observation, saved.Actor, saved.RecordedAt) {
		return storedPostgresReplicationBridgeAttachObservation{}, invalidPostgresReplicationBridgeAttachRecovery()
	}
	return saved, nil
}

func matchesInterruptedPostgresBridgeAttachObservation(scope PostgresReplicationBridgeAttachRecovery,
	observed change.PostgresReplicationBridgeAttachObservation, actor workexecution.Identity, at time.Time,
) bool {
	recovery := change.PostgresReplicationBridgeAttachRecovery{
		Attach: scope.Attach, Attached: scope.Attached, AttachedRevision: scope.AttachedRevision,
	}
	return observed.Validate(recovery, scope.Created, scope.CreatedRevision) == nil &&
		freshPostgresReplicationStandbyObservation(observed.ObservedAt, scope.Attach.ExpiresAt, at) &&
		(scope.seedPredecessor.SeedStageRetiredRevision == 0 ||
			!at.Before(scope.seedRetiredRecordedAt) && !observed.ObservedAt.Before(scope.seedRetiredObservedAt) &&
				validBridgeRetirementActor(scope.Forward.Executor, actor, scope.seedRetiredActor))
}
