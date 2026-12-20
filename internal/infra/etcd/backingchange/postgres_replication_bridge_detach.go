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
	postgresReplicationBridgeDetachKind   = "postgres-replication-bridge-detach"
	postgresReplicationBridgeDetachedKind = "postgres-replication-bridge-detached"
)

type storedPostgresReplicationBridgeDetach struct {
	Forward             AttemptRef                                      `json:"forward"`
	ObservationEvidence workexecution.Input                             `json:"observation_evidence"`
	ExecutorRevision    int64                                           `json:"executor_revision"`
	Preflight           change.PostgresReplicationBridgeDetachPreflight `json:"preflight"`
	Actor               workexecution.Identity                          `json:"actor"`
	AdmittedAt          time.Time                                       `json:"admitted_at"`
	ExpiresAt           time.Time                                       `json:"expires_at"`
}

type storedPostgresReplicationBridgeDetached struct {
	Forward          AttemptRef                               `json:"forward"`
	GrantEvidence    workexecution.Input                      `json:"grant_evidence"`
	ExecutorRevision int64                                    `json:"executor_revision"`
	Detached         change.PostgresReplicationBridgeDetached `json:"detached"`
	RecordedAt       time.Time                                `json:"recorded_at"`
}

func postgresReplicationBridgeDetachKey(workID string) string {
	return StateKey(workID) + "/postgres-replication-bridge-detach"
}

func postgresReplicationBridgeDetachedKey(workID string) string {
	return StateKey(workID) + "/postgres-replication-bridge-detached"
}

type PreparedPostgresReplicationBridgeDetach struct {
	Change         workqueue.Change
	Grant          change.PostgresReplicationBridgeDetachGrant
	GrantRevision  int64
	Detached       change.PostgresReplicationBridgeDetached
	Evidence       workexecution.Input
	ReplayRevision int64
	Absent         bool
}

type postgresReplicationBridgeDetachHistory struct {
	Grant            change.PostgresReplicationBridgeDetachGrant
	GrantEvidence    workexecution.Input
	Detached         change.PostgresReplicationBridgeDetached
	DetachedRevision int64
	DetachedEvidence workexecution.Input
	RecordedAt       time.Time
	Conditions       []keyvalue.Condition
}

// PrepareInterruptedPostgresReplicationBridgeDetach grants one disconnect of
// the exact source's private endpoint. A nil preflight is lookup-only. The
// caller joins authenticated session conditions before commit or replay.
func (repository *Repository) PrepareInterruptedPostgresReplicationBridgeDetach(
	ctx context.Context,
	ref AttemptRef,
	revision int64,
	actor workexecution.Identity,
	observationRevision int64,
	preflight *change.PostgresReplicationBridgeDetachPreflight,
	at time.Time,
) (PreparedPostgresReplicationBridgeDetach, error) {
	var zero PreparedPostgresReplicationBridgeDetach
	scope, history, err := repository.readInterruptedPostgresReplicationBridgeDetach(
		ctx,
		ref,
		revision,
		actor,
		observationRevision,
		at,
	)
	if err != nil {
		return zero, err
	}
	result := PreparedPostgresReplicationBridgeDetach{Change: workqueue.Change{Conditions: history.Conditions}}
	if history.Grant.Revision > 0 {
		if preflight != nil && *preflight != history.Grant.Preflight {
			return zero, invalidPostgresReplicationBridgeDetach()
		}
		result.Grant, result.GrantRevision, result.ReplayRevision = history.Grant, history.Grant.Revision, history.Grant.Revision
		result.Evidence = history.GrantEvidence
		return result, nil
	}
	if preflight == nil {
		result.Absent = true
		return result, nil
	}
	grant := change.PostgresReplicationBridgeDetachGrant{Preflight: *preflight, Actor: actor, AdmittedAt: at,
		ExpiresAt: at.Add(change.PostgresReplicationPrivateBridgeGrantWindow)}
	if at.Before(scope.observationStoredAt) ||
		!validBridgeRetirementActor(ref.Executor, actor, scope.observationActor) ||
		preflight.Validate(scope.Observation, observationRevision, scope.Slot.Source.Target.ContainerID) != nil ||
		!freshPostgresReplicationStandbyObservation(preflight.Observed.ObservedAt, scope.Observation.ObservedAt, at) ||
		at.Sub(preflight.Observed.ObservedAt) > change.PostgresReplicationPrivateBridgeGrantWindow ||
		len(history.Conditions)+1 > scope.replicationCleanupGuardLimit() {
		return zero, invalidPostgresReplicationBridgeDetach()
	}
	raw, err := encode(postgresReplicationBridgeDetachKind, storedPostgresReplicationBridgeDetach{
		Forward: ref, ObservationEvidence: scope.ObservationEvidence, ExecutorRevision: scope.executorRevision,
		Preflight: grant.Preflight, Actor: actor, AdmittedAt: at, ExpiresAt: grant.ExpiresAt,
	})
	if err != nil {
		return zero, err
	}
	result.Grant = grant
	result.Evidence = evidence(raw, scope.Created.Scope)
	result.Change.Mutations = []keyvalue.Mutation{
		{Type: keyvalue.MutationPut, Key: postgresReplicationBridgeDetachKey(ref.WorkID), Value: raw},
	}
	return result, nil
}

// PrepareInterruptedPostgresReplicationBridgeDetached records positive empty
// readback of a consumed detach. A later Agent may observe only after expiry.
func (repository *Repository) PrepareInterruptedPostgresReplicationBridgeDetached(
	ctx context.Context,
	ref AttemptRef,
	revision int64,
	actor workexecution.Identity,
	observationRevision, grantRevision int64,
	observed *change.PostgresReplicationBridgeDetached,
	at time.Time,
) (PreparedPostgresReplicationBridgeDetach, error) {
	var zero PreparedPostgresReplicationBridgeDetach
	scope, history, err := repository.readInterruptedPostgresReplicationBridgeDetach(
		ctx,
		ref,
		revision,
		actor,
		observationRevision,
		at,
	)
	if err != nil {
		return zero, err
	}
	grant := history.Grant
	if grant.Revision == 0 || grantRevision != grant.Revision {
		return zero, invalidPostgresReplicationBridgeDetach()
	}
	result := PreparedPostgresReplicationBridgeDetach{Change: workqueue.Change{Conditions: history.Conditions},
		Grant: grant, GrantRevision: grant.Revision}
	if history.DetachedRevision > 0 {
		if observed != nil && *observed != history.Detached {
			return zero, invalidPostgresReplicationBridgeDetach()
		}
		result.Detached, result.Evidence, result.ReplayRevision = history.Detached, history.DetachedEvidence, history.DetachedRevision
		return result, nil
	}
	if observed == nil {
		result.Absent = true
		return result, nil
	}
	if !matchesInterruptedPostgresBridgeDetached(*observed, grant, actor, at) ||
		len(history.Conditions)+1 > scope.replicationCleanupGuardLimit() {
		return zero, invalidPostgresReplicationBridgeDetach()
	}
	raw, err := encode(postgresReplicationBridgeDetachedKind, storedPostgresReplicationBridgeDetached{
		Forward: ref, GrantEvidence: history.GrantEvidence, ExecutorRevision: scope.executorRevision, Detached: *observed, RecordedAt: at,
	})
	if err != nil {
		return zero, err
	}
	result.Detached, result.Evidence = *observed, evidence(raw, scope.Created.Scope)
	result.Change.Mutations = []keyvalue.Mutation{
		{Type: keyvalue.MutationPut, Key: postgresReplicationBridgeDetachedKey(ref.WorkID), Value: raw},
	}
	return result, nil
}

func (repository *Repository) readInterruptedPostgresReplicationBridgeDetach(
	ctx context.Context,
	ref AttemptRef,
	revision int64,
	actor workexecution.Identity,
	observationRevision int64,
	at time.Time,
) (PostgresReplicationBridgeAttachRecovery, postgresReplicationBridgeDetachHistory, error) {
	scope, err := repository.ReadInterruptedPostgresReplicationBridgeAttach(ctx, ref, revision, actor, at)
	if err != nil {
		return scope, postgresReplicationBridgeDetachHistory{}, err
	}
	if observationRevision <= 0 || scope.ObservationRevision != observationRevision ||
		scope.Observation.SourceEndpointID == "" {
		return scope, postgresReplicationBridgeDetachHistory{}, invalidPostgresReplicationBridgeDetach()
	}
	history, err := repository.readPostgresReplicationBridgeDetachHistory(ctx, ref, revision, scope, at)
	if err == nil && history.Grant.Revision > 0 && history.DetachedRevision == 0 &&
		history.Grant.Actor != actor && at.Before(history.Grant.ExpiresAt) {
		return scope, postgresReplicationBridgeDetachHistory{}, invalidPostgresReplicationBridgeDetach()
	}
	return scope, history, err
}

func (repository *Repository) readPostgresReplicationBridgeDetachHistory(
	ctx context.Context,
	ref AttemptRef,
	revision int64,
	scope PostgresReplicationBridgeAttachRecovery,
	at time.Time,
) (postgresReplicationBridgeDetachHistory, error) {
	var result postgresReplicationBridgeDetachHistory
	grantKey, receiptKey := postgresReplicationBridgeDetachKey(
		ref.WorkID,
	), postgresReplicationBridgeDetachedKey(
		ref.WorkID,
	)
	rows, err := repository.readExact(ctx, revision, grantKey, receiptKey)
	if err != nil {
		return result, err
	}
	defer keyvalue.ClearValues(rows)
	guard := []keyvalue.Condition{{Key: grantKey}, {Key: receiptKey}}
	if row := rows[0]; row != nil {
		saved, err := decode[storedPostgresReplicationBridgeDetach](
			postgresReplicationBridgeDetachKind,
			row,
			grantKey,
			revision,
		)
		grant := change.PostgresReplicationBridgeDetachGrant{
			Preflight:  saved.Preflight,
			Actor:      saved.Actor,
			Revision:   row.ModRevision,
			AdmittedAt: saved.AdmittedAt,
			ExpiresAt:  saved.ExpiresAt,
			Replay:     true,
		}
		if err != nil || row.Version != 1 || saved.Forward != ref ||
			saved.ObservationEvidence != scope.ObservationEvidence ||
			!validBridgeRetirementActor(ref.Executor, saved.Actor, scope.observationActor) ||
			!validPostgresReplicationDetachRecordSession(scope, saved.Actor, saved.ExecutorRevision, row.ModRevision) ||
			grant.AdmittedAt.Before(scope.observationStoredAt) ||
			grant.AdmittedAt.After(at) ||
			!grant.ExpiresAt.Equal(grant.AdmittedAt.Add(change.PostgresReplicationPrivateBridgeGrantWindow)) ||
			grant.Validate(
				scope.Observation,
				scope.ObservationRevision,
				scope.Slot.Source.Target.ContainerID,
				ref.Executor,
				scope.Replacement,
			) != nil {
			return postgresReplicationBridgeDetachHistory{}, invalidPostgresReplicationBridgeDetach()
		}
		result.Grant, result.GrantEvidence = grant, evidence(row.Value, scope.Created.Scope)
		guard[0].ModRevision = row.ModRevision
	}
	if row := rows[1]; row != nil {
		saved, err := decode[storedPostgresReplicationBridgeDetached](
			postgresReplicationBridgeDetachedKind,
			row,
			receiptKey,
			revision,
		)
		if err != nil || row.Version != 1 || result.Grant.Revision == 0 || row.ModRevision <= result.Grant.Revision ||
			saved.Forward != ref || saved.GrantEvidence != result.GrantEvidence ||
			!validBridgeRetirementActor(ref.Executor, scope.Replacement, saved.Detached.Actor) ||
			!validPostgresReplicationDetachRecordSession(
				scope,
				saved.Detached.Actor,
				saved.ExecutorRevision,
				row.ModRevision,
			) ||
			saved.RecordedAt.After(
				at,
			) || !matchesInterruptedPostgresBridgeDetached(saved.Detached, result.Grant, saved.Detached.Actor, saved.RecordedAt) {
			return postgresReplicationBridgeDetachHistory{}, invalidPostgresReplicationBridgeDetach()
		}
		result.Detached, result.DetachedRevision = saved.Detached, row.ModRevision
		result.DetachedEvidence, result.RecordedAt = evidence(row.Value, scope.Created.Scope), saved.RecordedAt
		guard[1].ModRevision = row.ModRevision
	}
	result.Conditions, err = scope.joinReplicationCleanupConditions(scope.Conditions, guard)
	return result, err
}

func validPostgresReplicationDetachRecordSession(scope PostgresReplicationBridgeAttachRecovery,
	actor workexecution.Identity, executorRevision, rowRevision int64,
) bool {
	return executorRevision > scope.Attach.Revision && executorRevision > scope.AttachedRevision &&
		executorRevision < rowRevision &&
		executorRevision <= scope.executorRevision &&
		(actor == scope.Replacement || rowRevision < scope.executorRevision)
}

func matchesInterruptedPostgresBridgeDetached(
	detached change.PostgresReplicationBridgeDetached,
	grant change.PostgresReplicationBridgeDetachGrant,
	actor workexecution.Identity,
	at time.Time,
) bool {
	if detached.Validate(grant, actor) != nil || actor != grant.Actor &&
		(actor.Generation <= grant.Actor.Generation || detached.Empty.ObservedAt.Before(grant.ExpiresAt)) {
		return false
	}
	return freshPostgresReplicationStandbyObservation(detached.Empty.ObservedAt, grant.AdmittedAt, at)
}

func invalidPostgresReplicationBridgeDetach() error {
	return conflict("PostgreSQL bridge detach requires the exact source-only observation and one consumed grant")
}
