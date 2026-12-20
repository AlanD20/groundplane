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
	postgresReplicationStandbyRemovalRetryKind     = "postgres-replication-standby-removal-retry"
	postgresReplicationStandbyRemovalRetryHeadKind = "postgres-replication-standby-removal-retry-head"
)

type storedStandbyRemovalRetryHead struct {
	PriorRevision int64 `json:"prior_revision"`
}

type storedStandbyRemovalRetry struct {
	Forward               AttemptRef                                    `json:"forward"`
	ExecutorRevision      int64                                         `json:"executor_revision"`
	Retry                 change.PostgresReplicationStandbyRemovalRetry `json:"retry"`
	OriginalGrantRevision int64                                         `json:"original_grant_revision"`
	OriginalGrantEvidence workexecution.Input                           `json:"original_grant_evidence"`
	PriorParentRevision   int64                                         `json:"prior_parent_revision,omitempty"`
	PriorEvidence         workexecution.Input                           `json:"prior_evidence"`
	AdmittedAt            time.Time                                     `json:"admitted_at"`
	ExpiresAt             time.Time                                     `json:"expires_at"`
}

func postgresReplicationStandbyRemovalRetryHeadKey(workID string) string {
	return StateKey(workID) + "/postgres-replication-standby-removal-retry-head"
}

func postgresReplicationStandbyRemovalRetryKey(workID string, priorRevision int64) string {
	return StateKey(workID) + "/postgres-replication-standby-removal-retry/" + strconv.FormatInt(priorRevision, 10)
}

// PrepareInterruptedPostgresReplicationStandbyRemovalRetry attaches fresh
// unchanged custody to one successor grant. The old effect must be expired.
func (repository *Repository) PrepareInterruptedPostgresReplicationStandbyRemovalRetry(
	ctx context.Context,
	ref AttemptRef,
	revision int64,
	actor workexecution.Identity,
	retry change.PostgresReplicationStandbyRemovalRetry,
	at time.Time,
) (PreparedInterruptedPostgresReplicationStandbyRemoval, error) {
	var zero PreparedInterruptedPostgresReplicationStandbyRemoval
	scope, err := repository.ReadInterruptedPostgresReplicationStandbyRemoval(ctx, ref, revision, actor, at)
	if err != nil {
		return zero, err
	}
	active := scope.RemovalGrant
	if retry.PriorGrantRevision > 0 && active.PriorGrantRevision == retry.PriorGrantRevision &&
		retry.Actor == actor && active.Actor == actor && active.Observation.Equal(retry.Observation) {
		return PreparedInterruptedPostgresReplicationStandbyRemoval{
			Change:         workqueue.Change{Conditions: scope.Conditions},
			Grant:          active,
			GrantEvidence:  scope.RemovalGrantEvidence,
			ReplayRevision: active.Revision,
		}, nil
	}
	if scope.RemovedRevision != 0 || !validStandbyRemovalRetry(scope, active, retry, actor, at) {
		return zero, invalidPostgresReplicationStandbyRemoval()
	}
	key := postgresReplicationStandbyRemovalRetryKey(ref.WorkID, active.Revision)
	rows, err := repository.readExact(ctx, revision, key)
	if err != nil {
		return zero, err
	}
	defer keyvalue.ClearValues(rows)
	if rows[0] != nil {
		return zero, invalidPostgresReplicationStandbyRemoval()
	}
	guards, err := joinPostgresReplicationStandbyConditions(scope.Conditions, []keyvalue.Condition{{Key: key}})
	if err != nil {
		return zero, err
	}
	saved := storedStandbyRemovalRetry{Forward: ref, ExecutorRevision: scope.executorRevision, Retry: retry,
		OriginalGrantRevision: scope.originalRemovalGrant.Revision, OriginalGrantEvidence: scope.originalRemovalEvidence,
		PriorParentRevision: active.PriorGrantRevision, PriorEvidence: scope.RemovalGrantEvidence,
		AdmittedAt: at, ExpiresAt: at.Add(change.PostgresReplicationStandbyRemovalWindow)}
	grant := saved.grant(scope.CustodyRevision, revision+1, false)
	if grant.Validate(
		scope.Forward,
		scope.Create,
		scope.Created,
		scope.CreatedRevision,
		scope.Launch,
		scope.LaunchRevision,
		actor,
	) != nil {
		return zero, invalidPostgresReplicationStandbyRemoval()
	}
	raw, err := encode(postgresReplicationStandbyRemovalRetryKind, saved)
	if err != nil {
		return zero, err
	}
	head, err := encode(
		postgresReplicationStandbyRemovalRetryHeadKind,
		storedStandbyRemovalRetryHead{PriorRevision: active.Revision},
	)
	if err != nil {
		return zero, err
	}
	transaction := workqueue.Change{Conditions: guards, Mutations: []keyvalue.Mutation{
		{Type: keyvalue.MutationPut, Key: key, Value: raw},
		{Type: keyvalue.MutationPut, Key: postgresReplicationStandbyRemovalRetryHeadKey(ref.WorkID), Value: head},
	}}
	if err := repository.validatePostgresReplicationCleanupBounds(ctx, transaction, true); err != nil {
		keyvalue.ClearMutationValues(transaction.Mutations)
		return zero, err
	}
	grant.Revision = 0
	return PreparedInterruptedPostgresReplicationStandbyRemoval{Change: transaction, Grant: grant,
		GrantEvidence: evidence(raw, scope.Cutover.Plan)}, nil
}

func validStandbyRemovalRetry(
	scope InterruptedPostgresReplicationStandbyRemoval,
	prior change.PostgresReplicationStandbyRemovalGrant,
	retry change.PostgresReplicationStandbyRemovalRetry,
	actor workexecution.Identity,
	at time.Time,
) bool {
	return retry.Validate(
		prior,
		scope.Forward,
		scope.Create,
		scope.Created,
		scope.CreatedRevision,
		scope.Launch,
		scope.LaunchRevision,
		actor,
	) == nil &&
		freshPostgresReplicationStandbyObservation(retry.Observation.ObservedAt, prior.ExpiresAt, at)
}

func (saved storedStandbyRemovalRetry) grant(
	custodyRevision, revision int64,
	replay bool,
) change.PostgresReplicationStandbyRemovalGrant {
	return change.PostgresReplicationStandbyRemovalGrant{
		Observation:        saved.Retry.Observation,
		CustodyRevision:    custodyRevision,
		PriorGrantRevision: saved.Retry.PriorGrantRevision,
		Actor:              saved.Retry.Actor,
		Revision:           revision,
		AdmittedAt:         saved.AdmittedAt,
		ExpiresAt:          saved.ExpiresAt,
		Replay:             replay,
	}
}

func (repository *Repository) readInterruptedStandbyRemovalRetry(ctx context.Context, ref AttemptRef, revision int64,
	scope *InterruptedPostgresReplicationStandbyRemoval, at time.Time,
) error {
	headKey := postgresReplicationStandbyRemovalRetryHeadKey(ref.WorkID)
	rows, err := repository.readExact(ctx, revision, headKey)
	if err != nil {
		return err
	}
	defer keyvalue.ClearValues(rows)
	row := rows[0]
	if row == nil {
		return nil
	}
	head, err := decode[storedStandbyRemovalRetryHead](
		postgresReplicationStandbyRemovalRetryHeadKind,
		row,
		headKey,
		revision,
	)
	if err != nil || head.PriorRevision < scope.originalRemovalGrant.Revision || head.PriorRevision >= row.ModRevision {
		return invalidPostgresReplicationStandbyRemoval()
	}
	child, err := repository.openStandbyRemovalRetryRow(
		ctx,
		ref,
		revision,
		*scope,
		head.PriorRevision,
		row.ModRevision,
		at,
	)
	if err != nil {
		return err
	}
	prior, priorEvidence, priorGuard, err := repository.openStandbyRemovalRetryPredecessor(
		ctx,
		ref,
		revision,
		*scope,
		child.record,
		at,
	)
	if err != nil {
		return err
	}
	if !validStandbyRemovalRetry(
		*scope,
		prior,
		child.record.Retry,
		child.record.Retry.Actor,
		child.record.AdmittedAt,
	) ||
		child.grant.Actor != scope.Replacement && at.Before(child.grant.ExpiresAt) {
		return invalidPostgresReplicationStandbyRemoval()
	}
	scope.RemovalRetryPrior, scope.RemovalRetryPriorEvidence = prior, priorEvidence
	scope.RemovalGrant, scope.RemovalGrantEvidence = child.grant, child.evidence
	guards := []keyvalue.Condition{child.guard}
	if priorGuard.Key != "" {
		guards = append(guards, priorGuard)
	}
	scope.Conditions, err = joinPostgresReplicationStandbyConditions(scope.Conditions, guards)
	return err
}

func (repository *Repository) openStandbyRemovalRetryPredecessor(ctx context.Context, ref AttemptRef, revision int64,
	scope InterruptedPostgresReplicationStandbyRemoval, child storedStandbyRemovalRetry, at time.Time,
) (change.PostgresReplicationStandbyRemovalGrant, workexecution.Input, keyvalue.Condition, error) {
	var zero openedStandbyRemovalRetry
	if child.PriorParentRevision == 0 {
		if child.Retry.PriorGrantRevision != scope.originalRemovalGrant.Revision ||
			child.PriorEvidence != scope.originalRemovalEvidence {
			return zero.grant, zero.evidence, zero.guard, invalidPostgresReplicationStandbyRemoval()
		}
		return scope.originalRemovalGrant, scope.originalRemovalEvidence, zero.guard, nil
	}
	prior, err := repository.openStandbyRemovalRetryRow(
		ctx,
		ref,
		revision,
		scope,
		child.PriorParentRevision,
		child.Retry.PriorGrantRevision,
		at,
	)
	if err != nil {
		return zero.grant, zero.evidence, zero.guard, err
	}
	if prior.evidence != child.PriorEvidence || prior.record.ExecutorRevision > child.ExecutorRevision ||
		!validBridgeRetirementActor(ref.Executor, child.Retry.Actor, prior.grant.Actor) {
		return zero.grant, zero.evidence, zero.guard, invalidPostgresReplicationStandbyRemoval()
	}
	return prior.grant, prior.evidence, prior.guard, nil
}

type openedStandbyRemovalRetry struct {
	record   storedStandbyRemovalRetry
	grant    change.PostgresReplicationStandbyRemovalGrant
	guard    keyvalue.Condition
	evidence workexecution.Input
}

func (repository *Repository) openStandbyRemovalRetryRow(ctx context.Context, ref AttemptRef, revision int64,
	scope InterruptedPostgresReplicationStandbyRemoval, priorRevision, grantRevision int64, at time.Time,
) (openedStandbyRemovalRetry, error) {
	var zero openedStandbyRemovalRetry
	key := postgresReplicationStandbyRemovalRetryKey(ref.WorkID, priorRevision)
	rows, err := repository.readExact(ctx, revision, key)
	if err != nil {
		return zero, err
	}
	defer keyvalue.ClearValues(rows)
	row := rows[0]
	saved, err := decode[storedStandbyRemovalRetry](postgresReplicationStandbyRemovalRetryKind, row, key, revision)
	if err != nil || row.Version != 1 || row.ModRevision != grantRevision || saved.Forward != ref ||
		saved.OriginalGrantRevision != scope.originalRemovalGrant.Revision || saved.OriginalGrantEvidence != scope.originalRemovalEvidence ||
		saved.Retry.PriorGrantRevision != priorRevision || priorRevision < scope.originalRemovalGrant.Revision || priorRevision >= grantRevision ||
		saved.PriorParentRevision != 0 &&
			(saved.PriorParentRevision < scope.originalRemovalGrant.Revision || saved.PriorParentRevision >= priorRevision) ||
		!validPostgresReplicationSlotRetirementSession(
			scope.InterruptedPostgresReplicationSlot,
			saved.Retry.Actor,
			saved.ExecutorRevision,
			row.ModRevision,
		) ||
		saved.AdmittedAt.After(
			at,
		) || !saved.ExpiresAt.Equal(saved.AdmittedAt.Add(change.PostgresReplicationStandbyRemovalWindow)) {
		return zero, invalidPostgresReplicationStandbyRemoval()
	}
	original, baseline := scope.originalRemovalGrant, saved.Retry
	baseline.PriorGrantRevision = original.Revision
	if !validStandbyRemovalRetry(scope, original, baseline, saved.Retry.Actor, saved.AdmittedAt) {
		return zero, invalidPostgresReplicationStandbyRemoval()
	}
	grant := saved.grant(scope.CustodyRevision, grantRevision, true)
	if grant.Validate(
		scope.Forward,
		scope.Create,
		scope.Created,
		scope.CreatedRevision,
		scope.Launch,
		scope.LaunchRevision,
		scope.Replacement,
	) != nil {
		return zero, invalidPostgresReplicationStandbyRemoval()
	}
	return openedStandbyRemovalRetry{record: saved, grant: grant,
		guard: keyvalue.Condition{
			Key:         key,
			ModRevision: row.ModRevision,
		}, evidence: evidence(row.Value, scope.Cutover.Plan)}, nil
}
