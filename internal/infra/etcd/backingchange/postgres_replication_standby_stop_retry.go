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

const (
	postgresReplicationStandbyStopRetryKind     = "postgres-replication-standby-stop-retry"
	postgresReplicationStandbyStopRetryHeadKind = "postgres-replication-standby-stop-retry-head"
)

type storedStandbyStopRetryHead struct {
	PriorRevision int64 `json:"prior_revision"`
}

type storedStandbyStopRetry struct {
	Forward               AttemptRef                                           `json:"forward"`
	Actor                 workexecution.Identity                               `json:"actor"`
	ExecutorRevision      int64                                                `json:"executor_revision"`
	Observation           change.PostgresReplicationStandbyRecoveryObservation `json:"observation"`
	OriginalGrantRevision int64                                                `json:"original_grant_revision"`
	OriginalGrantEvidence workexecution.Input                                  `json:"original_grant_evidence"`
	PriorRevision         int64                                                `json:"prior_revision"`
	PriorParentRevision   int64                                                `json:"prior_parent_revision,omitempty"`
	PriorEvidence         workexecution.Input                                  `json:"prior_evidence"`
	AdmittedAt            time.Time                                            `json:"admitted_at"`
	ExpiresAt             time.Time                                            `json:"expires_at"`
}

func postgresReplicationStandbyStopRetryHeadKey(workID string) string {
	return StateKey(workID) + "/postgres-replication-standby-stop-retry-head"
}

func postgresReplicationStandbyStopRetryKey(workID string, priorRevision int64) string {
	return StateKey(workID) + "/postgres-replication-standby-stop-retry/" + strconv.FormatInt(priorRevision, 10)
}

// PrepareInterruptedPostgresReplicationStandbyStopRetry admits a new bounded
// round only when the exact original running process is freshly reobserved
// after its active grant expires. The proof and successor are atomic.
func (repository *Repository) PrepareInterruptedPostgresReplicationStandbyStopRetry(ctx context.Context,
	ref AttemptRef, revision int64, actor workexecution.Identity, priorGrantRevision int64,
	observed change.PostgresReplicationStandbyRecoveryObservation, at time.Time,
) (PreparedInterruptedPostgresReplicationStandbyStop, error) {
	var zero PreparedInterruptedPostgresReplicationStandbyStop
	scope, err := repository.ReadInterruptedPostgresReplicationStandbyStop(ctx, ref, revision, actor, at)
	if err != nil {
		return zero, err
	}
	active := scope.StopGrant
	if priorGrantRevision > 0 && active.PriorGrantRevision == priorGrantRevision &&
		active.Actor == actor && active.Observation.Equal(observed) {
		return PreparedInterruptedPostgresReplicationStandbyStop{Change: workqueue.Change{Conditions: scope.Conditions},
			Grant: active, GrantEvidence: scope.StopGrantEvidence, ReplayRevision: active.Revision}, nil
	}
	if priorGrantRevision <= 0 || priorGrantRevision != active.Revision || scope.StoppedRevision != 0 ||
		scope.StandbyRemovalClaimed ||
		!matchesStandbyStopRetryObservation(active.Observation, observed, active.ExpiresAt, at) {
		return zero, invalidPostgresReplicationStandbyStop()
	}
	key := postgresReplicationStandbyStopRetryKey(ref.WorkID, priorGrantRevision)
	guards, err := repository.requirePostgresReplicationStandbyAbsence(ctx, revision, scope.Conditions, key)
	if err != nil {
		return zero, err
	}
	grant := active
	grant.Observation, grant.PriorGrantRevision, grant.Actor = observed, active.Revision, actor
	grant.Revision, grant.AdmittedAt, grant.ExpiresAt, grant.Replay = revision+1, at, at.Add(
		change.PostgresReplicationStandbyStopWindow,
	), false
	if grant.Validate(
		scope.Forward,
		scope.Create,
		scope.Created,
		scope.CreatedRevision,
		scope.Launch,
		scope.LaunchRevision,
		actor,
	) != nil {
		return zero, invalidPostgresReplicationStandbyStop()
	}
	raw, err := encode(postgresReplicationStandbyStopRetryKind, storedStandbyStopRetry{
		Forward: ref, Actor: actor, ExecutorRevision: scope.executorRevision, Observation: observed,
		OriginalGrantRevision: scope.originalStopGrantRevision, OriginalGrantEvidence: scope.originalStopGrantEvidence,
		PriorRevision: active.Revision, PriorParentRevision: active.PriorGrantRevision, PriorEvidence: scope.StopGrantEvidence,
		AdmittedAt: grant.AdmittedAt, ExpiresAt: grant.ExpiresAt,
	})
	if err != nil {
		return zero, err
	}
	head, err := encode(
		postgresReplicationStandbyStopRetryHeadKind,
		storedStandbyStopRetryHead{PriorRevision: priorGrantRevision},
	)
	if err != nil {
		return zero, err
	}
	transaction := workqueue.Change{Conditions: guards, Mutations: []keyvalue.Mutation{
		{Type: keyvalue.MutationPut, Key: key, Value: raw},
		{Type: keyvalue.MutationPut, Key: postgresReplicationStandbyStopRetryHeadKey(ref.WorkID), Value: head},
	}}
	if err := repository.validatePostgresReplicationCleanupBounds(ctx, transaction, true); err != nil {
		keyvalue.ClearMutationValues(transaction.Mutations)
		return zero, err
	}
	grant.Revision = 0
	return PreparedInterruptedPostgresReplicationStandbyStop{Change: transaction, Grant: grant,
		GrantEvidence: evidence(raw, scope.Cutover.Plan)}, nil
}

func matchesStandbyStopRetryObservation(
	prior, observed change.PostgresReplicationStandbyRecoveryObservation,
	expiresAt, at time.Time,
) bool {
	prior.ObservedAt = observed.ObservedAt
	return prior.Equal(observed) && freshPostgresReplicationStandbyObservation(observed.ObservedAt, expiresAt, at)
}

func (repository *Repository) requirePostgresReplicationStandbyAbsence(ctx context.Context, revision int64,
	guards []keyvalue.Condition, key string,
) ([]keyvalue.Condition, error) {
	rows, err := repository.readExact(ctx, revision, key)
	if err != nil {
		return nil, err
	}
	defer keyvalue.ClearValues(rows)
	if rows[0] != nil {
		return nil, invalidPostgresReplicationInterruptedStandby()
	}
	return joinPostgresReplicationStandbyConditions(guards, []keyvalue.Condition{{Key: key}})
}

func (repository *Repository) readInterruptedStandbyStopRetry(ctx context.Context, ref AttemptRef, revision int64,
	scope *InterruptedPostgresReplicationStandbyStop, at time.Time,
) error {
	headKey := postgresReplicationStandbyStopRetryHeadKey(ref.WorkID)
	rows, err := repository.readExact(ctx, revision, headKey)
	if err != nil {
		return err
	}
	defer keyvalue.ClearValues(rows)
	if rows[0] == nil {
		return nil
	}
	row := rows[0]
	head, err := decode[storedStandbyStopRetryHead](postgresReplicationStandbyStopRetryHeadKind, row, headKey, revision)
	if err != nil || head.PriorRevision < scope.originalStopGrantRevision || head.PriorRevision >= row.ModRevision {
		return invalidPostgresReplicationStandbyStop()
	}
	child, childGrant, childGuard, childEvidence, err := repository.openStandbyStopRetryRow(ctx, ref, revision, *scope,
		head.PriorRevision, row.ModRevision, at)
	if err != nil {
		return err
	}
	try, proof, guards, err := repository.openStandbyStopRetryPredecessor(ctx, ref, revision, *scope, child, at)
	if err != nil {
		return err
	}
	if !matchesStandbyStopRetryObservation(try.Observation, child.Observation, try.ExpiresAt, child.AdmittedAt) ||
		child.Actor != scope.Replacement && at.Before(child.ExpiresAt) {
		return invalidPostgresReplicationStandbyStop()
	}
	scope.StopRetryPrior, scope.StopRetryPriorEvidence = try, proof
	scope.StopGrant, scope.StopGrantEvidence = childGrant, childEvidence
	scope.Conditions, err = joinPostgresReplicationStandbyConditions(
		scope.Conditions,
		guards,
		[]keyvalue.Condition{childGuard},
	)
	return err
}

func (repository *Repository) openStandbyStopRetryPredecessor(ctx context.Context, ref AttemptRef, revision int64,
	scope InterruptedPostgresReplicationStandbyStop, child storedStandbyStopRetry, at time.Time,
) (change.PostgresReplicationStandbyStopGrant, workexecution.Input, []keyvalue.Condition, error) {
	var zero change.PostgresReplicationStandbyStopGrant
	if child.PriorParentRevision == 0 {
		if child.PriorRevision != scope.StopGrant.Revision || child.PriorEvidence != scope.StopGrantEvidence ||
			!validBridgeRetirementActor(ref.Executor, child.Actor, scope.StopGrant.Actor) {
			return zero, workexecution.Input{}, nil, invalidPostgresReplicationStandbyStop()
		}
		return scope.StopGrant, scope.StopGrantEvidence, nil, nil
	}
	parent, prior, guard, proof, err := repository.openStandbyStopRetryRow(ctx, ref, revision, scope,
		child.PriorParentRevision, child.PriorRevision, at)
	if err != nil {
		return zero, workexecution.Input{}, nil, err
	}
	if proof != child.PriorEvidence || parent.ExecutorRevision > child.ExecutorRevision ||
		!validBridgeRetirementActor(ref.Executor, child.Actor, parent.Actor) {
		return zero, workexecution.Input{}, nil, invalidPostgresReplicationStandbyStop()
	}
	return prior, proof, []keyvalue.Condition{guard}, nil
}

func (repository *Repository) openStandbyStopRetryRow(ctx context.Context, ref AttemptRef, revision int64,
	scope InterruptedPostgresReplicationStandbyStop, priorRevision, grantRevision int64, at time.Time,
) (storedStandbyStopRetry, change.PostgresReplicationStandbyStopGrant, keyvalue.Condition, workexecution.Input, error) {
	var zero storedStandbyStopRetry
	var grant change.PostgresReplicationStandbyStopGrant
	var guard keyvalue.Condition
	var proof workexecution.Input
	key := postgresReplicationStandbyStopRetryKey(ref.WorkID, priorRevision)
	rows, err := repository.readExact(ctx, revision, key)
	if err != nil {
		return zero, grant, guard, proof, err
	}
	defer keyvalue.ClearValues(rows)
	row := rows[0]
	saved, err := decode[storedStandbyStopRetry](postgresReplicationStandbyStopRetryKind, row, key, revision)
	if err != nil || row.Version != 1 || row.ModRevision != grantRevision || saved.Forward != ref ||
		saved.OriginalGrantRevision != scope.originalStopGrantRevision || saved.OriginalGrantEvidence != scope.originalStopGrantEvidence ||
		saved.PriorRevision != priorRevision || priorRevision < scope.originalStopGrantRevision || priorRevision >= grantRevision ||
		saved.PriorParentRevision != 0 &&
			(saved.PriorParentRevision < scope.originalStopGrantRevision || saved.PriorParentRevision >= priorRevision) ||
		!validPostgresReplicationSlotRetirementSession(
			scope.InterruptedPostgresReplicationSlot,
			saved.Actor,
			saved.ExecutorRevision,
			row.ModRevision,
		) ||
		!matchesStandbyStopRetryObservation(
			scope.StopGrant.Observation,
			saved.Observation,
			scope.StopGrant.ExpiresAt,
			saved.AdmittedAt,
		) ||
		saved.AdmittedAt.After(
			at,
		) || !saved.ExpiresAt.Equal(saved.AdmittedAt.Add(change.PostgresReplicationStandbyStopWindow)) {
		return zero, grant, guard, proof, invalidPostgresReplicationStandbyStop()
	}
	grant = scope.StopGrant
	grant.Observation, grant.PriorGrantRevision, grant.Actor = saved.Observation, priorRevision, saved.Actor
	grant.Revision, grant.AdmittedAt, grant.ExpiresAt, grant.Replay = grantRevision, saved.AdmittedAt, saved.ExpiresAt, true
	if grant.Validate(
		scope.Forward,
		scope.Create,
		scope.Created,
		scope.CreatedRevision,
		scope.Launch,
		scope.LaunchRevision,
		scope.Replacement,
	) != nil {
		return zero, change.PostgresReplicationStandbyStopGrant{}, guard, proof, invalidPostgresReplicationStandbyStop()
	}
	return saved, grant, keyvalue.Condition{
			Key:         key,
			ModRevision: row.ModRevision,
		}, evidence(
			row.Value,
			scope.Cutover.Plan,
		), nil
}
