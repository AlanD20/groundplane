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
	postgresReplicationStandbyAccessRetirementRetryKind     = "postgres-replication-standby-access-retirement-retry"
	postgresReplicationStandbyAccessRetirementRetryHeadKind = "postgres-replication-standby-access-retirement-retry-head"
)

type storedStandbyAccessRetirementRetryHead struct {
	PriorRevision int64 `json:"prior_revision"`
}

type storedStandbyAccessRetirementRetry struct {
	Forward               AttemptRef                                                        `json:"forward"`
	ExecutorRevision      int64                                                             `json:"executor_revision"`
	Observation           change.PostgresReplicationStandbyAccessRetirementRetryObservation `json:"observation"`
	OriginalGrantRevision int64                                                             `json:"original_grant_revision"`
	OriginalGrantEvidence workexecution.Input                                               `json:"original_grant_evidence"`
	Prior                 change.PostgresReplicationStandbyAccessRetirementGrant            `json:"prior"`
	PriorEvidence         workexecution.Input                                               `json:"prior_evidence"`
	AdmittedAt            time.Time                                                         `json:"admitted_at"`
	ExpiresAt             time.Time                                                         `json:"expires_at"`
}

func postgresReplicationStandbyAccessRetirementRetryHeadKey(workID string) string {
	return StateKey(workID) + "/postgres-replication-standby-access-retirement-retry-head"
}

func postgresReplicationStandbyAccessRetirementRetryKey(workID string, priorRevision int64) string {
	return StateKey(
		workID,
	) + "/postgres-replication-standby-access-retirement-retry/" + strconv.FormatInt(
		priorRevision,
		10,
	)
}

// PrepareInterruptedPostgresReplicationStandbyAccessRetirementRetry records
// fresh custody and its one-use grant in the same commit, competing with a
// positive absence receipt and any previously published retry.
func (repository *Repository) PrepareInterruptedPostgresReplicationStandbyAccessRetirementRetry(ctx context.Context,
	ref AttemptRef, revision int64, actor workexecution.Identity, priorGrantRevision int64,
	observed change.PostgresReplicationStandbyAccessRetirementRetryObservation, at time.Time,
) (PreparedInterruptedPostgresReplicationStandbyAccessRetirement, error) {
	var zero PreparedInterruptedPostgresReplicationStandbyAccessRetirement
	scope, err := repository.ReadInterruptedPostgresReplicationStandbyAccessRetirement(ctx, ref, revision, actor, at)
	if err != nil {
		return zero, err
	}
	active := scope.AccessRetirement
	if priorGrantRevision > 0 && active.Retry != nil && active.Actor == actor &&
		active.Retry.PreviousGrantRevision == priorGrantRevision && *active.Retry == observed {
		return PreparedInterruptedPostgresReplicationStandbyAccessRetirement{
			Change:         workqueue.Change{Conditions: scope.Conditions},
			Grant:          active,
			Evidence:       scope.AccessRetirementEvidence,
			ReplayRevision: active.Revision,
		}, nil
	}
	if priorGrantRevision <= 0 || priorGrantRevision != active.Revision || scope.AccessRetiredRevision != 0 ||
		!scope.validStandbyAccessRetryObservation(active, observed, actor, at) {
		return zero, invalidPostgresReplicationStandbyAccessRetirement()
	}
	key := postgresReplicationStandbyAccessRetirementRetryKey(ref.WorkID, priorGrantRevision)
	guards, err := repository.requirePostgresReplicationStandbyAbsence(ctx, revision, scope.Conditions, key)
	if err != nil {
		return zero, err
	}
	stored := storedStandbyAccessRetirementRetry{
		Forward:               ref,
		ExecutorRevision:      scope.executorRevision,
		Observation:           observed,
		OriginalGrantRevision: scope.originalAccessGrantRevision,
		OriginalGrantEvidence: scope.originalAccessGrantEvidence,
		Prior:                 active,
		PriorEvidence:         scope.AccessRetirementEvidence,
		AdmittedAt:            at,
		ExpiresAt:             at.Add(change.PostgresReplicationStandbyAccessRetirementWindow),
	}
	raw, err := encode(postgresReplicationStandbyAccessRetirementRetryKind, stored)
	if err != nil {
		return zero, err
	}
	proof := evidence(raw, scope.Cutover.Plan)
	grant := stored.grant(revision+1, proof, false)
	if !scope.validStandbyAccessRetirementGrant(grant, actor) {
		return zero, invalidPostgresReplicationStandbyAccessRetirement()
	}
	head, err := encode(
		postgresReplicationStandbyAccessRetirementRetryHeadKind,
		storedStandbyAccessRetirementRetryHead{PriorRevision: priorGrantRevision},
	)
	if err != nil {
		return zero, err
	}
	transaction := workqueue.Change{Conditions: guards, Mutations: []keyvalue.Mutation{
		{Type: keyvalue.MutationPut, Key: key, Value: raw},
		{
			Type:  keyvalue.MutationPut,
			Key:   postgresReplicationStandbyAccessRetirementRetryHeadKey(ref.WorkID),
			Value: head,
		},
	}}
	if err := repository.validatePostgresReplicationCleanupBounds(ctx, transaction, true); err != nil {
		keyvalue.ClearMutationValues(transaction.Mutations)
		return zero, err
	}
	grant.Revision, grant.RetryRevision = 0, 0
	return PreparedInterruptedPostgresReplicationStandbyAccessRetirement{
		Change:   transaction,
		Grant:    grant,
		Evidence: proof,
	}, nil
}

func (stored storedStandbyAccessRetirementRetry) grant(revision int64, proof workexecution.Input,
	replay bool,
) change.PostgresReplicationStandbyAccessRetirementGrant {
	grant := stored.Prior
	grant.Actor, grant.Revision, grant.AdmittedAt, grant.ExpiresAt, grant.Replay =
		stored.Observation.Actor, revision, stored.AdmittedAt, stored.ExpiresAt, replay
	grant.Retry, grant.RetryRevision, grant.RetryEvidence = &stored.Observation, revision, proof
	return grant
}

func (scope InterruptedPostgresReplicationStandbyAccessRetirement) validStandbyAccessRetryObservation(
	prior change.PostgresReplicationStandbyAccessRetirementGrant,
	observed change.PostgresReplicationStandbyAccessRetirementRetryObservation,
	actor workexecution.Identity,
	at time.Time,
) bool {
	return observed.Validate(scope.RemovalGrant, scope.Forward, scope.Create, scope.Created, scope.CreatedRevision,
		scope.Launch, scope.LaunchRevision, prior, actor) == nil &&
		freshPostgresReplicationStandbyObservation(observed.ObservedAt, prior.ExpiresAt, at)
}
