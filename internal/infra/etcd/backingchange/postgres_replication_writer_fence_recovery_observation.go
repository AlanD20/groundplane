package backingchange

import (
	"context"
	"slices"
	"strconv"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/postgres16protocol"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

const postgresReplicationWriterFenceRecoveryObservationKind = "postgres-replication-writer-fence-recovery-observation"

type postgresReplicationWriterFenceRecoveryBasis struct {
	Intent                  change.PostgresReplicationWriterFenceIntent        `json:"intent"`
	ServingEvidence         workexecution.Input                                `json:"serving_evidence"`
	Plan                    workexecution.Input                                `json:"plan"`
	StandbyRevision         int64                                              `json:"standby_revision"`
	StandbyEvidence         workexecution.Input                                `json:"standby_evidence"`
	FenceRevision           int64                                              `json:"fence_revision"`
	FenceEvidence           workexecution.Input                                `json:"fence_evidence"`
	FenceRecordedAt         time.Time                                          `json:"fence_recorded_at"`
	GrantRevision           int64                                              `json:"grant_revision"`
	GrantEvidence           workexecution.Input                                `json:"grant_evidence"`
	GrantRecovery           change.PostgresReplicationWriterFenceGrantRecovery `json:"grant_recovery,omitzero"`
	DisconnectRetryRevision int64                                              `json:"disconnect_retry_revision,omitempty"`
	DisconnectRetryEvidence workexecution.Input                                `json:"disconnect_retry_evidence,omitzero"`
	DisconnectRetryRecovery change.PostgresReplicationWriterFenceGrantRecovery `json:"disconnect_retry_recovery,omitzero"`
	IsolationRevision       int64                                              `json:"isolation_revision,omitempty"`
	IsolationEvidence       workexecution.Input                                `json:"isolation_evidence,omitzero"`
	IsolationRecovery       change.PostgresReplicationWriterIsolationRecovery  `json:"isolation_recovery,omitzero"`
	DrainGrantRevision      int64                                              `json:"drain_grant_revision,omitempty"`
	DrainGrantEvidence      workexecution.Input                                `json:"drain_grant_evidence,omitzero"`
	DrainRevision           int64                                              `json:"drain_revision,omitempty"`
	DrainEvidence           workexecution.Input                                `json:"drain_evidence,omitzero"`
}

type storedPostgresReplicationWriterFenceRecoveryObservation struct {
	Forward               AttemptRef                                               `json:"forward"`
	Actor                 workexecution.Identity                                   `json:"actor"`
	ExecutorRevision      int64                                                    `json:"executor_revision"`
	Basis                 postgresReplicationWriterFenceRecoveryBasis              `json:"basis"`
	Observation           change.PostgresReplicationWriterFenceRecoveryObservation `json:"observation"`
	RecordedAt            time.Time                                                `json:"recorded_at"`
	FreshGrantScopeSHA256 string                                                   `json:"fresh_grant_scope_sha256,omitempty"`
}

type PreparedInterruptedPostgresReplicationWriterFenceRecoveryObservation struct {
	Change         workqueue.Change
	Observation    change.PostgresReplicationWriterFenceRecoveryObservation
	Evidence       workexecution.Input
	ReplayRevision int64
	key            string
	basis          postgresReplicationWriterFenceRecoveryBasis
	sealedEvidence workexecution.Input
	sealedGuards   []keyvalue.Condition
}

func postgresReplicationWriterFenceRecoveryObservationKey(workID string, actor workexecution.Identity) string {
	return StateKey(workID) + "/postgres-replication-writer-fence-recovery-observation/" +
		actor.AgentID + "/" + strconv.FormatUint(actor.Generation, 10)
}

func (scope InterruptedPostgresReplicationWriterFence) recoveryObservationKey() string {
	key := postgresReplicationWriterFenceRetryObservationKey(
		scope.Forward.WorkItemID,
		scope.Replacement,
		scope.Grant,
		scope.DisconnectContinuation,
	)
	if scope.Isolation.Recovery != (change.PostgresReplicationWriterIsolationRecovery{}) {
		key += "/isolation/" + strconv.FormatInt(scope.IsolationRevision, 10)
	}
	return key
}

func postgresReplicationWriterFenceRetryObservationKey(workID string, actor workexecution.Identity,
	grant change.PostgresReplicationWriterFenceGrant, retry *change.PostgresReplicationWriterDisconnectRetryGrant,
) string {
	key := postgresReplicationWriterFencePostAdmissionObservationKey(workID, actor, grant)
	if retry != nil {
		key += "/retry/" + strconv.FormatInt(retry.Revision, 10)
	}
	return key
}

func postgresReplicationWriterFencePostAdmissionObservationKey(workID string, actor workexecution.Identity,
	grant change.PostgresReplicationWriterFenceGrant,
) string {
	key := postgresReplicationWriterFenceRecoveryObservationKey(workID, actor)
	if grant.Recovery != (change.PostgresReplicationWriterFenceGrantRecovery{}) {
		key += "/disconnect/" + strconv.FormatInt(grant.Revision, 10)
	}
	return key
}

func (scope InterruptedPostgresReplicationWriterFence) recoveryObservationBasis() postgresReplicationWriterFenceRecoveryBasis {
	basis := postgresReplicationWriterFenceRecoveryBasis{
		Intent:            scope.Intent,
		ServingEvidence:   scope.servingEvidence,
		Plan:              scope.Cutover.Plan,
		StandbyRevision:   scope.Standby.Revision,
		StandbyEvidence:   scope.Standby.Receipt.Proof,
		FenceRevision:     scope.FenceRevision,
		FenceEvidence:     scope.FenceEvidence,
		FenceRecordedAt:   scope.FenceRecordedAt,
		GrantRevision:     scope.Grant.Revision,
		GrantEvidence:     scope.GrantEvidence,
		GrantRecovery:     scope.Grant.Recovery,
		IsolationRevision: scope.IsolationRevision,
		IsolationEvidence: scope.IsolationEvidence,
		IsolationRecovery: scope.Isolation.Recovery,
		DrainRevision:     scope.DrainRevision,
		DrainEvidence:     scope.DrainEvidence,
	}
	if scope.DrainGrant != nil {
		basis.DrainGrantRevision, basis.DrainGrantEvidence = scope.DrainGrant.Revision, scope.DrainGrantEvidence
	}
	if retry := scope.DisconnectContinuation; retry != nil {
		basis.DisconnectRetryRevision, basis.DisconnectRetryEvidence = retry.Revision, scope.DisconnectContinuationEvidence
		basis.DisconnectRetryRecovery = retry.Recovery
	}
	return basis
}

func (basis postgresReplicationWriterFenceRecoveryBasis) admitsExecutorRevision(
	actor workexecution.Identity,
	revision int64,
) bool {
	if revision > basis.latestRevision() {
		return true
	}
	recovered := basis.IsolationRecovery
	retry := basis.DisconnectRetryRecovery
	if retry.Actor == actor && retry.ExecutorRevision > 0 && revision >= retry.ExecutorRevision &&
		revision > max(basis.StandbyRevision, basis.FenceRevision, basis.DrainGrantRevision, basis.DrainRevision) {
		return basis.IsolationRevision == 0 || recovered.Actor == actor && revision >= recovered.ExecutorRevision
	}
	grant := basis.GrantRecovery
	if grant.Actor == actor && grant.ExecutorRevision > 0 && revision >= grant.ExecutorRevision &&
		revision > max(basis.StandbyRevision, basis.FenceRevision, basis.DrainGrantRevision, basis.DrainRevision) {
		return basis.IsolationRevision == 0 || recovered.Actor == actor && revision >= recovered.ExecutorRevision
	}
	return recovered.Actor == actor && recovered.ExecutorRevision > 0 && revision >= recovered.ExecutorRevision &&
		revision > max(
			basis.StandbyRevision,
			basis.FenceRevision,
			basis.GrantRevision,
			basis.DrainGrantRevision,
			basis.DrainRevision,
		)
}

func (basis postgresReplicationWriterFenceRecoveryBasis) latestRevision() int64 {
	return max(basis.StandbyRevision, basis.FenceRevision, basis.GrantRevision,
		basis.DisconnectRetryRevision, basis.IsolationRevision, basis.DrainGrantRevision, basis.DrainRevision)
}

// PrepareInterruptedPostgresReplicationWriterFenceRecoveryObservation records
// the immutable readback for one replacement generation. It holds the original
// and candidate resources and does not advance the pending FenceOriginal.
func (repository *Repository) PrepareInterruptedPostgresReplicationWriterFenceRecoveryObservation(
	ctx context.Context, ref AttemptRef, revision int64, actor workexecution.Identity,
	observed change.PostgresReplicationWriterFenceRecoveryObservation, at time.Time,
	resolve PostgresReplicationWriterFenceRecoveryAuthority,
) (PreparedInterruptedPostgresReplicationWriterFenceRecoveryObservation, error) {
	var zero PreparedInterruptedPostgresReplicationWriterFenceRecoveryObservation
	scope, err := repository.ReadInterruptedPostgresReplicationWriterFence(ctx, ref, revision, actor, at, resolve)
	if err != nil {
		return zero, err
	}
	if scope.Grant.Revision > 0 && at.Before(scope.Grant.ExpiresAt) ||
		scope.DisconnectContinuation != nil && at.Before(scope.DisconnectContinuation.ExpiresAt) &&
			!scope.completedFreshDisconnectRetry() {
		return zero, invalidInterruptedPostgresReplicationWriterFence()
	}
	return prepareInterruptedWriterFenceObservation(ref, actor, scope, observed, at, "")
}

func prepareInterruptedWriterFenceObservation(
	ref AttemptRef,
	actor workexecution.Identity,
	scope InterruptedPostgresReplicationWriterFence,
	observed change.PostgresReplicationWriterFenceRecoveryObservation,
	at time.Time,
	freshScopeSHA256 string,
) (PreparedInterruptedPostgresReplicationWriterFenceRecoveryObservation, error) {
	var zero PreparedInterruptedPostgresReplicationWriterFenceRecoveryObservation
	result := PreparedInterruptedPostgresReplicationWriterFenceRecoveryObservation{
		Change: workqueue.Change{Conditions: scope.Conditions},
		key:    scope.recoveryObservationKey(), basis: scope.recoveryObservationBasis(),
		sealedGuards: slices.Clone(scope.Conditions),
	}
	if scope.RecoveryObservationRevision > 0 {
		if !observed.Equal(scope.RecoveryObservation) {
			return zero, invalidInterruptedPostgresReplicationWriterFence()
		}
		result.Observation, result.Evidence, result.ReplayRevision =
			scope.RecoveryObservation, scope.RecoveryObservationEvidence, scope.RecoveryObservationRevision
		result.sealedEvidence = result.Evidence
		return result, nil
	}
	if !matchesInterruptedPostgresReplicationWriterFenceRecoveryObservation(scope, observed, at) ||
		!validWriterFenceObservationAdmission(scope, observed, freshScopeSHA256) {
		return zero, invalidInterruptedPostgresReplicationWriterFence()
	}
	observed.Backends = slices.Clone(observed.Backends)
	raw, err := encode(
		postgresReplicationWriterFenceRecoveryObservationKind,
		storedPostgresReplicationWriterFenceRecoveryObservation{
			Forward:               ref,
			Actor:                 actor,
			ExecutorRevision:      scope.executorRevision,
			Basis:                 result.basis,
			Observation:           observed,
			RecordedAt:            at,
			FreshGrantScopeSHA256: freshScopeSHA256,
		},
	)
	if err != nil {
		return zero, err
	}
	result.Observation, result.Evidence = observed, evidence(raw, scope.Cutover.Plan)
	result.sealedEvidence = result.Evidence
	result.Change.Mutations = []keyvalue.Mutation{{Type: keyvalue.MutationPut, Key: result.key, Value: raw}}
	return result, nil
}

func (repository *Repository) readInterruptedPostgresReplicationWriterFenceRecoveryObservation(
	ctx context.Context,
	ref AttemptRef,
	revision int64,
	scope *InterruptedPostgresReplicationWriterFence,
	at time.Time,
) error {
	key := scope.recoveryObservationKey()
	rows, err := repository.readExact(ctx, revision, key)
	if err != nil {
		return err
	}
	defer keyvalue.ClearValues(rows)
	guard := keyvalue.Condition{Key: key}
	if row := rows[0]; row != nil {
		basis := scope.recoveryObservationBasis()
		saved, err := decode[storedPostgresReplicationWriterFenceRecoveryObservation](
			postgresReplicationWriterFenceRecoveryObservationKind, row, key, revision)
		if err != nil || row.Version != 1 || saved.Forward != ref || saved.Actor != scope.Replacement ||
			saved.Basis != basis || !basis.admitsExecutorRevision(saved.Actor, saved.ExecutorRevision) ||
			saved.ExecutorRevision >= row.ModRevision || saved.ExecutorRevision > scope.executorRevision ||
			saved.RecordedAt.After(
				at,
			) || !matchesInterruptedPostgresReplicationWriterFenceRecoveryObservation(*scope, saved.Observation, saved.RecordedAt) ||
			!validWriterFenceObservationAdmission(*scope, saved.Observation, saved.FreshGrantScopeSHA256) {
			return invalidInterruptedPostgresReplicationWriterFence()
		}
		scope.RecoveryObservation, scope.RecoveryObservationRevision = saved.Observation, row.ModRevision
		scope.recoveryObservationExecutorRevision = saved.ExecutorRevision
		scope.freshGrantObservation = saved.FreshGrantScopeSHA256 != ""
		scope.RecoveryObservationEvidence, scope.RecoveryObservationRecordedAt = evidence(
			row.Value,
			scope.Cutover.Plan,
		), saved.RecordedAt
		guard.ModRevision = row.ModRevision
	}
	scope.Conditions, err = joinPostgresCredentialReadConditionsWithin(
		keyvalue.MaximumDirectPostgresRestoreOperationsPerArm, scope.Conditions, []keyvalue.Condition{guard})
	return err
}

func validWriterFenceObservationAdmission(scope InterruptedPostgresReplicationWriterFence,
	observed change.PostgresReplicationWriterFenceRecoveryObservation, freshScopeSHA256 string,
) bool {
	if retry := scope.DisconnectContinuation; retry != nil {
		if !observed.ObservedAt.Before(retry.ExpiresAt) || scope.completedFreshDisconnectRetry() {
			return freshScopeSHA256 == "" && observed.DisconnectRetryRevision == 0
		}
		return scope.IsolationRevision == 0 && freshScopeSHA256 != "" &&
			retry.Recovery.ScopeSHA256 == freshScopeSHA256 && retry.Recovery.Actor == scope.Replacement &&
			observed.DisconnectRetryRevision == retry.Revision && observed.State == change.PostgresReplicationWriterIsolated &&
			!observed.ObservedAt.Before(retry.AdmittedAt)
	}
	if observed.DisconnectRetryRevision != 0 {
		return false
	}
	if scope.Grant.Revision == 0 || !observed.ObservedAt.Before(scope.Grant.ExpiresAt) {
		return freshScopeSHA256 == ""
	}
	tag := scope.Grant.Recovery
	return freshScopeSHA256 != "" && tag.ScopeSHA256 == freshScopeSHA256 && tag.Actor == scope.Replacement &&
		observed.State == change.PostgresReplicationWriterIsolated && !observed.ObservedAt.Before(scope.Grant.AdmittedAt)
}

func (scope InterruptedPostgresReplicationWriterFence) completedFreshDisconnectRetry() bool {
	retry := scope.DisconnectContinuation
	return retry != nil && scope.IsolationRevision > retry.Revision &&
		scope.Replacement == retry.Recovery.Actor && scope.Isolation.Recovery.Actor == scope.Replacement &&
		scope.Isolation.Recovery.DisconnectRetryRevision == retry.Revision &&
		scope.isolationOrigin.DisconnectRetryRevision == retry.Revision
}

func matchesInterruptedPostgresReplicationWriterFenceRecoveryObservation(
	scope InterruptedPostgresReplicationWriterFence,
	observed change.PostgresReplicationWriterFenceRecoveryObservation,
	at time.Time,
) bool {
	if scope.Isolation.Recovery != (change.PostgresReplicationWriterIsolationRecovery{}) {
		floor, floorErr := postgres16protocol.ParseWALLSN(scope.isolationOrigin.Source.FlushLSN)
		actual, actualErr := postgres16protocol.ParseWALLSN(observed.Source.FlushLSN)
		if floorErr != nil || actualErr != nil || actual < floor {
			return false
		}
	}
	return freshPostgresReplicationStandbyObservation(observed.ObservedAt, scope.Forward.Deadline, at) &&
		observed.Validate(scope.Forward, scope.Standby.Standby, scope.Intent, scope.Grant,
			scope.Isolation, scope.IsolationRevision, scope.DrainGrant, scope.Drain, scope.DrainRevision) == nil
}
