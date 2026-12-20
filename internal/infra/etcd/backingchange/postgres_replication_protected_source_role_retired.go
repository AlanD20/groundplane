package backingchange

import (
	"context"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

const postgresReplicationProtectedSourceRoleRetiredKind = "backing-change-postgres-replication-protected-source-role-retired"

type storedPostgresReplicationProtectedSourceRoleRetired struct {
	Binding                postgresReplicationProtectedSourceRoleRetirementBinding `json:"binding"`
	RoleRetirementEvidence workexecution.Input                                     `json:"role_retirement_evidence"`
	ExecutorRevision       int64                                                   `json:"executor_revision"`
	Retired                change.PostgresReplicationProtectedSourceRoleRetired    `json:"retired"`
	RecordedAt             time.Time                                               `json:"recorded_at"`
}

type PreparedInterruptedPostgresReplicationProtectedSourceRoleRetired struct {
	Change         workqueue.Change
	Retired        change.PostgresReplicationProtectedSourceRoleRetired
	Evidence       workexecution.Input
	ReplayRevision int64
}

func postgresReplicationProtectedSourceRoleRetiredKey(workID string) string {
	return StateKey(workID) + "/postgres-replication-protected-source-role-retired"
}

// PrepareInterruptedPostgresReplicationProtectedSourceRoleRetired records
// verified role absence and the source readback. Work, the private bridge,
// outstanding TLS files and every cleanup claim stay held.
func (repository *Repository) PrepareInterruptedPostgresReplicationProtectedSourceRoleRetired(
	ctx context.Context, ref AttemptRef, revision int64, actor workexecution.Identity,
	retired change.PostgresReplicationProtectedSourceRoleRetired, at time.Time,
) (PreparedInterruptedPostgresReplicationProtectedSourceRoleRetired, error) {
	var zero PreparedInterruptedPostgresReplicationProtectedSourceRoleRetired
	scope, err := repository.ReadInterruptedPostgresReplicationProtectedSourceRoleRetirement(
		ctx,
		ref,
		revision,
		actor,
		at,
	)
	if err != nil {
		return zero, err
	}
	if retired.Actor != actor {
		return zero, invalidPostgresReplicationProtectedSourceRoleRetirement()
	}
	result := PreparedInterruptedPostgresReplicationProtectedSourceRoleRetired{
		Change: workqueue.Change{Conditions: scope.Conditions}, Retired: retired,
	}
	if scope.RoleRetiredRevision > 0 {
		if scope.RoleRetired != retired {
			return zero, invalidPostgresReplicationProtectedSourceRoleRetirement()
		}
		result.Evidence, result.ReplayRevision = scope.RoleRetiredEvidence, scope.RoleRetiredRevision
		return result, nil
	}
	if scope.RoleRetirement.Revision == 0 || !scope.validProtectedSourceRoleRetired(actor, retired, at) ||
		len(scope.Conditions)+1 > scope.replicationCleanupGuardLimit() {
		return zero, invalidPostgresReplicationProtectedSourceRoleRetirement()
	}
	raw, err := encode(
		postgresReplicationProtectedSourceRoleRetiredKind,
		storedPostgresReplicationProtectedSourceRoleRetired{
			Binding:                scope.protectedSourceRoleRetirementBinding(ref, actor),
			RoleRetirementEvidence: scope.RoleRetirementEvidence,
			ExecutorRevision:       scope.executorRevision,
			Retired:                retired,
			RecordedAt:             at,
		},
	)
	if err != nil {
		return zero, err
	}
	result.Change.Mutations = []keyvalue.Mutation{{
		Type: keyvalue.MutationPut, Key: postgresReplicationProtectedSourceRoleRetiredKey(ref.WorkID), Value: raw,
	}}
	result.Evidence = evidence(raw, scope.Cutover.Plan)
	return result, nil
}

func (scope *InterruptedPostgresReplicationProtectedSourceRoleRetirement) openProtectedSourceRoleRetired(
	ref AttemptRef, revision int64, row *keyvalue.KeyValue, at time.Time,
) error {
	key := postgresReplicationProtectedSourceRoleRetiredKey(ref.WorkID)
	saved, err := decode[storedPostgresReplicationProtectedSourceRoleRetired](
		postgresReplicationProtectedSourceRoleRetiredKind, row, key, revision)
	expected := scope.protectedSourceRoleRetirementBinding(ref, saved.Retired.Actor)
	if err != nil || row.Version != 1 || scope.RoleRetirement.Revision <= 0 ||
		row.ModRevision <= scope.RoleRetirement.Revision || saved.Binding != expected ||
		saved.RoleRetirementEvidence != scope.RoleRetirementEvidence ||
		!validBridgeRetirementActor(ref.Executor, scope.Replacement, saved.Retired.Actor) ||
		!validBridgeRetirementActor(ref.Executor, saved.Retired.Actor, scope.RoleRetirement.Actor) ||
		saved.ExecutorRevision <= max(scope.Install.Revision, scope.SourceReceiptRevision) ||
		saved.ExecutorRevision >= row.ModRevision || saved.ExecutorRevision > scope.executorRevision ||
		saved.Retired.Actor != scope.RoleRetirement.Actor && saved.ExecutorRevision <= scope.RoleRetirement.Revision ||
		saved.RecordedAt.After(
			at,
		) || !scope.validProtectedSourceRoleRetired(saved.Retired.Actor, saved.Retired, saved.RecordedAt) {
		return invalidPostgresReplicationProtectedSourceRoleRetirement()
	}
	scope.RoleRetired, scope.RoleRetiredRevision, scope.RoleRetiredRecordedAt = saved.Retired, row.ModRevision, saved.RecordedAt
	scope.RoleRetiredEvidence = evidence(row.Value, scope.Cutover.Plan)
	return nil
}

func (scope InterruptedPostgresReplicationProtectedSourceRoleRetirement) validProtectedSourceRoleRetired(
	actor workexecution.Identity, retired change.PostgresReplicationProtectedSourceRoleRetired, at time.Time,
) bool {
	grant := scope.RoleRetirement
	// The admitted actor can report its fresh execution inside the window,
	// even though reopening the grant itself can only authorize readback.
	grant.Replay = actor != grant.Actor || !retired.Observation.ObservedAt.Before(grant.ExpiresAt)
	return retired.Validate(
		scope.Forward,
		scope.Receipt,
		scope.Install,
		scope.Reload,
		grant,
		actor,
	) == nil &&
		freshPostgresReplicationStandbyObservation(retired.Observation.ObservedAt, grant.AdmittedAt, at)
}
