package backingchange

import (
	"context"
	"slices"
	"strconv"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

const (
	postgresReplicationWriterRecoveryDrainKind     = "postgres-replication-writer-recovery-drain"
	postgresReplicationWriterRecoveryDrainHeadKind = "postgres-replication-writer-recovery-drain-head"
	postgresReplicationWriterRecoveryDrainedKind   = "postgres-replication-writer-recovery-drained"
)

type storedPostgresReplicationWriterRecoveryDrainHead struct {
	PriorRevision int64 `json:"prior_revision"`
}

type storedPostgresReplicationWriterRecoveryDrain struct {
	Forward          AttemptRef                                         `json:"forward"`
	Basis            postgresReplicationWriterFenceRecoveryBasis        `json:"basis"`
	ExecutorRevision int64                                              `json:"executor_revision"`
	PriorPredecessor int64                                              `json:"prior_predecessor"`
	PriorEvidence    workexecution.Input                                `json:"prior_evidence,omitzero"`
	Grant            change.PostgresReplicationWriterRecoveryDrainGrant `json:"grant"`
}

type storedPostgresReplicationWriterRecoveryDrained struct {
	Forward          AttemptRef                                           `json:"forward"`
	ExecutorRevision int64                                                `json:"executor_revision"`
	GrantEvidence    workexecution.Input                                  `json:"grant_evidence"`
	Receipt          change.PostgresReplicationWriterRecoveryDrainReceipt `json:"receipt"`
	RecordedAt       time.Time                                            `json:"recorded_at"`
}

type PreparedInterruptedPostgresReplicationWriterRecoveryDrain struct {
	Change         workqueue.Change
	Grant          change.PostgresReplicationWriterRecoveryDrainGrant
	Receipt        *change.PostgresReplicationWriterRecoveryDrainReceipt
	Evidence       workexecution.Input
	ReplayRevision int64
	seal           postgresWriterRecoveryDrainSeal
}

func postgresReplicationWriterRecoveryDrainHeadKey(workID string) string {
	return StateKey(workID) + "/postgres-replication-writer-recovery-drain-head"
}

func postgresReplicationWriterRecoveryDrainKey(workID string, prior int64) string {
	return StateKey(workID) + "/postgres-replication-writer-recovery-drain/" + strconv.FormatInt(prior, 10)
}

func postgresReplicationWriterRecoveryDrainedKey(workID string) string {
	return StateKey(workID) + "/postgres-replication-writer-recovery-drained"
}

// ConfirmInterruptedPostgresReplicationWriterRecoveryDrainDelivery confirms
// the exact observation and current drain history before inspection or retry.
func (repository *Repository) ConfirmInterruptedPostgresReplicationWriterRecoveryDrainDelivery(ctx context.Context,
	scope InterruptedPostgresReplicationWriterFence, session []keyvalue.Condition,
) error {
	if scope.IsolationRevision <= scope.Grant.Revision ||
		scope.RecoveryObservationRevision <= scope.IsolationRevision ||
		scope.RecoveryObservationEvidence.Validate() != nil ||
		scope.RecoveryDrainReceipt != nil ||
		!slices.Equal(scope.Conditions, scope.deliveryGuards) {
		return invalidInterruptedPostgresReplicationWriterFence()
	}
	guards, err := joinPostgresReplicationStandbyConditions(scope.Conditions, session)
	if err != nil {
		return err
	}
	return repository.confirmGrantReplay(ctx, guards, keyvalue.MaximumDirectPostgresRestoreOperationsPerArm)
}

// PrepareInterruptedPostgresReplicationWriterRecoveryDrain binds one exact
// fresh census to the current isolated primary and active recovery generation.
func (repository *Repository) PrepareInterruptedPostgresReplicationWriterRecoveryDrain(ctx context.Context,
	ref AttemptRef, revision int64, actor workexecution.Identity, priorRevision, observationRevision int64,
	observationEvidence workexecution.Input, preflight change.PostgresReplicationWriterFenceRecoveryObservation,
	at time.Time, resolve PostgresReplicationWriterFenceRecoveryAuthority,
) (PreparedInterruptedPostgresReplicationWriterRecoveryDrain, error) {
	var zero PreparedInterruptedPostgresReplicationWriterRecoveryDrain
	scope, err := repository.ReadInterruptedPostgresReplicationWriterFence(ctx, ref, revision, actor, at, resolve)
	if err != nil {
		return zero, err
	}
	if observationRevision <= 0 || observationRevision != scope.RecoveryObservationRevision ||
		observationEvidence != scope.RecoveryObservationEvidence {
		return zero, invalidInterruptedPostgresReplicationWriterFence()
	}
	parent := scope.RecoveryDrainGrant
	if parent != nil && parent.Actor == actor && parent.PriorRevision == priorRevision &&
		parent.ObservationRevision == observationRevision && parent.ObservationEvidence == observationEvidence &&
		parent.Preflight.Equal(preflight) {
		result := PreparedInterruptedPostgresReplicationWriterRecoveryDrain{
			Change:         workqueue.Change{Conditions: scope.Conditions},
			Grant:          *parent,
			Evidence:       scope.RecoveryDrainGrantEvidence,
			ReplayRevision: parent.Revision,
		}
		result.sealWriterRecoveryDrain(ref, priorRevision, observationRevision)
		return result, nil
	}
	if scope.RecoveryDrainReceipt != nil || scope.IsolationRevision <= scope.Grant.Revision ||
		(parent == nil && priorRevision != 0) || (parent != nil && (priorRevision != parent.Revision ||
		preflight.ObservedAt.Before(parent.ExpiresAt) || !preflight.ContinuesIsolatedWriter(parent.Preflight))) {
		return zero, invalidInterruptedPostgresReplicationWriterFence()
	}
	preflight.Backends = slices.Clone(preflight.Backends)
	grant := change.PostgresReplicationWriterRecoveryDrainGrant{PriorRevision: priorRevision,
		ObservationRevision: observationRevision, ObservationEvidence: observationEvidence, Actor: actor,
		Preflight: preflight, AdmittedAt: at, ExpiresAt: at.Add(change.PostgresReplicationWriterDrainWindow)}
	prospective := grant
	prospective.Revision = revision + 1
	if !scope.validWriterRecoveryDrainGrant(
		prospective,
		scope.RecoveryObservation,
		scope.RecoveryObservationRecordedAt,
	) {
		return zero, invalidInterruptedPostgresReplicationWriterFence()
	}
	saved := storedPostgresReplicationWriterRecoveryDrain{
		Forward: ref, Basis: scope.recoveryObservationBasis(), Grant: grant, ExecutorRevision: scope.executorRevision,
	}
	if parent != nil {
		saved.PriorPredecessor, saved.PriorEvidence = parent.PriorRevision, scope.RecoveryDrainGrantEvidence
	}
	return repository.prepareWriterRecoveryDrainRound(ctx, ref, revision, scope.Conditions, saved)
}

func (repository *Repository) prepareWriterRecoveryDrainRound(ctx context.Context,
	ref AttemptRef, revision int64, conditions []keyvalue.Condition, saved storedPostgresReplicationWriterRecoveryDrain,
) (PreparedInterruptedPostgresReplicationWriterRecoveryDrain, error) {
	var zero PreparedInterruptedPostgresReplicationWriterRecoveryDrain
	prior := saved.Grant.PriorRevision
	key := postgresReplicationWriterRecoveryDrainKey(ref.WorkID, prior)
	guards, err := repository.requirePostgresReplicationProtectedSetupAbsenceWithin(
		ctx, revision, keyvalue.MaximumDirectPostgresRestoreOperationsPerArm, conditions, key)
	if err != nil {
		return zero, err
	}
	raw, err := encode(postgresReplicationWriterRecoveryDrainKind, saved)
	if err != nil {
		return zero, err
	}
	head, err := encode(
		postgresReplicationWriterRecoveryDrainHeadKind,
		storedPostgresReplicationWriterRecoveryDrainHead{PriorRevision: prior},
	)
	if err != nil {
		clear(raw)
		return zero, err
	}
	result := PreparedInterruptedPostgresReplicationWriterRecoveryDrain{
		Change: workqueue.Change{Conditions: guards, Mutations: []keyvalue.Mutation{
			{Type: keyvalue.MutationPut, Key: key, Value: raw},
			{Type: keyvalue.MutationPut, Key: postgresReplicationWriterRecoveryDrainHeadKey(ref.WorkID), Value: head},
		}}, Evidence: evidence(raw, saved.Basis.Plan), Grant: saved.Grant,
	}
	result.sealWriterRecoveryDrain(ref, prior, saved.Grant.ObservationRevision)
	return result, nil
}

func (scope InterruptedPostgresReplicationWriterFence) validWriterRecoveryDrainGrant(
	grant change.PostgresReplicationWriterRecoveryDrainGrant,
	baseline change.PostgresReplicationWriterFenceRecoveryObservation,
	baselineRecordedAt time.Time,
) bool {
	return scope.IsolationRevision > scope.Grant.Revision && scope.Grant.Revision > scope.FenceRevision &&
		!grant.AdmittedAt.Before(baselineRecordedAt) &&
		grant.ExpiresAt.Equal(grant.AdmittedAt.Add(change.PostgresReplicationWriterDrainWindow)) &&
		grant.Validate(scope.Forward.Executor, grant.Actor, baseline) == nil &&
		matchesInterruptedPostgresReplicationWriterFenceRecoveryObservation(scope, grant.Preflight, grant.AdmittedAt)
}
