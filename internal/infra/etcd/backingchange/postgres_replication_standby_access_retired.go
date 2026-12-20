package backingchange

import (
	"context"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

const postgresReplicationStandbyAccessRetiredKind = "postgres-replication-standby-access-retired"

type storedPostgresReplicationStandbyAccessRetired struct {
	Forward          AttemptRef                                     `json:"forward"`
	ExecutorRevision int64                                          `json:"executor_revision"`
	GrantEvidence    workexecution.Input                            `json:"grant_evidence"`
	Retired          change.PostgresReplicationStandbyAccessRetired `json:"retired"`
	RecordedAt       time.Time                                      `json:"recorded_at"`
}

type PreparedInterruptedPostgresReplicationStandbyAccessRetired struct {
	Change         workqueue.Change
	Retired        change.PostgresReplicationStandbyAccessRetired
	Evidence       workexecution.Input
	ReplayRevision int64
}

func postgresReplicationStandbyAccessRetiredKey(workID string) string {
	return StateKey(workID) + "/postgres-replication-standby-access-retired"
}

// PrepareInterruptedPostgresReplicationStandbyAccessRetired records absence
// of the exact access binding while retaining every Work and resource claim.
func (repository *Repository) PrepareInterruptedPostgresReplicationStandbyAccessRetired(
	ctx context.Context,
	ref AttemptRef,
	revision int64,
	actor workexecution.Identity,
	retired change.PostgresReplicationStandbyAccessRetired,
	at time.Time,
) (PreparedInterruptedPostgresReplicationStandbyAccessRetired, error) {
	var zero PreparedInterruptedPostgresReplicationStandbyAccessRetired
	scope, err := repository.ReadInterruptedPostgresReplicationStandbyAccessRetirement(ctx, ref, revision, actor, at)
	if err != nil {
		return zero, err
	}
	if retired.Actor != actor {
		return zero, invalidPostgresReplicationStandbyAccessRetirement()
	}
	result := PreparedInterruptedPostgresReplicationStandbyAccessRetired{
		Change:  workqueue.Change{Conditions: scope.Conditions},
		Retired: retired,
	}
	if scope.AccessRetiredRevision > 0 {
		if retired != scope.AccessRetired {
			return zero, invalidPostgresReplicationStandbyAccessRetirement()
		}
		result.Evidence, result.ReplayRevision = scope.AccessRetiredEvidence, scope.AccessRetiredRevision
		return result, nil
	}
	if scope.AccessRetirement.Revision <= 0 || !scope.validStandbyAccessRetired(retired, actor, at) ||
		len(scope.Conditions) > keyvalue.MaximumDirectPostgresRestoreOperationsPerArm {
		return zero, invalidPostgresReplicationStandbyAccessRetirement()
	}
	raw, err := encode(postgresReplicationStandbyAccessRetiredKind, storedPostgresReplicationStandbyAccessRetired{
		Forward: ref, ExecutorRevision: scope.executorRevision, GrantEvidence: scope.AccessRetirementEvidence,
		Retired: retired, RecordedAt: at,
	})
	if err != nil {
		return zero, err
	}
	result.Change.Mutations = []keyvalue.Mutation{
		{Type: keyvalue.MutationPut, Key: postgresReplicationStandbyAccessRetiredKey(ref.WorkID), Value: raw},
	}
	result.Evidence = evidence(raw, scope.Cutover.Plan)
	return result, nil
}

func (scope *InterruptedPostgresReplicationStandbyAccessRetirement) openStandbyAccessRetired(
	ref AttemptRef, revision int64, row *keyvalue.KeyValue, at time.Time,
) error {
	saved, err := decode[storedPostgresReplicationStandbyAccessRetired](postgresReplicationStandbyAccessRetiredKind,
		row, postgresReplicationStandbyAccessRetiredKey(ref.WorkID), revision)
	if err != nil || row.Version != 1 || scope.AccessRetirement.Revision <= 0 ||
		row.ModRevision <= scope.AccessRetirement.Revision ||
		saved.Forward != ref ||
		saved.GrantEvidence != scope.AccessRetirementEvidence ||
		!validBridgeRetirementActor(ref.Executor, scope.Replacement, saved.Retired.Actor) ||
		!validBridgeRetirementActor(ref.Executor, saved.Retired.Actor, scope.AccessRetirement.Actor) ||
		!validPostgresReplicationSlotRetirementSession(scope.InterruptedPostgresReplicationSlot,
			saved.Retired.Actor, saved.ExecutorRevision, row.ModRevision) ||
		saved.Retired.Actor != scope.AccessRetirement.Actor &&
			saved.ExecutorRevision <= scope.AccessRetirement.Revision ||
		saved.RecordedAt.After(at) ||
		!scope.validStandbyAccessRetired(saved.Retired, saved.Retired.Actor, saved.RecordedAt) {
		return invalidPostgresReplicationStandbyAccessRetirement()
	}
	scope.AccessRetired, scope.AccessRetiredRevision, scope.AccessRetiredRecordedAt = saved.Retired, row.ModRevision, saved.RecordedAt
	scope.AccessRetiredEvidence = evidence(row.Value, scope.Cutover.Plan)
	return nil
}

func (scope InterruptedPostgresReplicationStandbyAccessRetirement) validStandbyAccessRetired(
	retired change.PostgresReplicationStandbyAccessRetired, actor workexecution.Identity, at time.Time,
) bool {
	grant := scope.AccessRetirement
	grant.Replay = actor != grant.Actor || !retired.ObservedAt.Before(grant.ExpiresAt)
	return retired.Validate(
		grant,
		scope.RemovalGrant,
		scope.Forward,
		scope.Create,
		scope.Created,
		scope.CreatedRevision,
		scope.Launch,
		scope.LaunchRevision,
		actor,
	) == nil &&
		freshPostgresReplicationStandbyObservation(retired.ObservedAt, grant.AdmittedAt, at)
}
