package backingchange

import (
	"context"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

const postgresReplicationProtectedSourceTLSRetiredKind = "backing-change-postgres-replication-protected-source-tls-retired"

type storedPostgresReplicationProtectedSourceTLSRetired struct {
	Binding               postgresReplicationProtectedSourceTLSRetirementBinding `json:"binding"`
	TLSRetirementEvidence workexecution.Input                                    `json:"tls_retirement_evidence"`
	ExecutorRevision      int64                                                  `json:"executor_revision"`
	Retired               change.PostgresReplicationProtectedSourceTLSRetired    `json:"retired"`
	RecordedAt            time.Time                                              `json:"recorded_at"`
}

type PreparedInterruptedPostgresReplicationProtectedSourceTLSRetired struct {
	Change         workqueue.Change
	Retired        change.PostgresReplicationProtectedSourceTLSRetired
	Evidence       workexecution.Input
	ReplayRevision int64
}

func postgresReplicationProtectedSourceTLSRetiredKey(workID string) string {
	return StateKey(workID) + "/postgres-replication-protected-source-tls-retired"
}

// PrepareInterruptedPostgresReplicationProtectedSourceTLSRetired records
// retirement of the exact prior journal. Work, the Seed helper, Slot and
// bridge claims stay held for the remaining preparation cleanup.
func (repository *Repository) PrepareInterruptedPostgresReplicationProtectedSourceTLSRetired(
	ctx context.Context, ref AttemptRef, revision int64, actor workexecution.Identity,
	retired change.PostgresReplicationProtectedSourceTLSRetired, at time.Time,
) (PreparedInterruptedPostgresReplicationProtectedSourceTLSRetired, error) {
	var zero PreparedInterruptedPostgresReplicationProtectedSourceTLSRetired
	scope, err := repository.ReadInterruptedPostgresReplicationProtectedSourceTLSRetirement(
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
		return zero, invalidPostgresReplicationProtectedSourceTLSRetirement()
	}
	result := PreparedInterruptedPostgresReplicationProtectedSourceTLSRetired{
		Change: workqueue.Change{Conditions: scope.Conditions}, Retired: retired,
	}
	if scope.TLSRetiredRevision > 0 {
		if scope.TLSRetired != retired {
			return zero, invalidPostgresReplicationProtectedSourceTLSRetirement()
		}
		result.Evidence, result.ReplayRevision = scope.TLSRetiredEvidence, scope.TLSRetiredRevision
		return result, nil
	}
	if scope.TLSRetirement.Revision <= 0 || !scope.validProtectedSourceTLSRetired(actor, retired, at) ||
		len(scope.Conditions)+1 > scope.replicationCleanupGuardLimit() {
		return zero, invalidPostgresReplicationProtectedSourceTLSRetirement()
	}
	raw, err := encode(
		postgresReplicationProtectedSourceTLSRetiredKind,
		storedPostgresReplicationProtectedSourceTLSRetired{
			Binding:               scope.protectedSourceTLSRetirementBinding(ref, actor),
			TLSRetirementEvidence: scope.TLSRetirementEvidence,
			ExecutorRevision:      scope.executorRevision,
			Retired:               retired,
			RecordedAt:            at,
		},
	)
	if err != nil {
		return zero, err
	}
	result.Change.Mutations = []keyvalue.Mutation{{
		Type: keyvalue.MutationPut, Key: postgresReplicationProtectedSourceTLSRetiredKey(ref.WorkID), Value: raw,
	}}
	result.Evidence = evidence(raw, scope.Cutover.Plan)
	return result, nil
}

func (scope *InterruptedPostgresReplicationProtectedSourceTLSRetirement) openProtectedSourceTLSRetired(
	ref AttemptRef, revision int64, row *keyvalue.KeyValue, at time.Time,
) error {
	key := postgresReplicationProtectedSourceTLSRetiredKey(ref.WorkID)
	saved, err := decode[storedPostgresReplicationProtectedSourceTLSRetired](
		postgresReplicationProtectedSourceTLSRetiredKind,
		row,
		key,
		revision,
	)
	expected := scope.protectedSourceTLSRetirementBinding(ref, saved.Retired.Actor)
	if err != nil || row.Version != 1 || scope.TLSRetirement.Revision <= 0 ||
		row.ModRevision <= scope.TLSRetirement.Revision ||
		saved.Binding != expected ||
		saved.TLSRetirementEvidence != scope.TLSRetirementEvidence ||
		!validBridgeRetirementActor(ref.Executor, scope.Replacement, saved.Retired.Actor) ||
		!validBridgeRetirementActor(ref.Executor, saved.Retired.Actor, scope.TLSRetirement.Actor) ||
		saved.ExecutorRevision <= max(scope.Install.Revision, scope.SourceReceiptRevision) ||
		saved.ExecutorRevision >= row.ModRevision ||
		saved.ExecutorRevision > scope.executorRevision ||
		saved.Retired.Actor != scope.TLSRetirement.Actor && saved.ExecutorRevision <= scope.TLSRetirement.Revision ||
		saved.RecordedAt.After(at) ||
		!scope.validProtectedSourceTLSRetired(saved.Retired.Actor, saved.Retired, saved.RecordedAt) {
		return invalidPostgresReplicationProtectedSourceTLSRetirement()
	}
	scope.TLSRetired, scope.TLSRetiredRevision, scope.TLSRetiredRecordedAt = saved.Retired, row.ModRevision, saved.RecordedAt
	scope.TLSRetiredEvidence = evidence(row.Value, scope.Cutover.Plan)
	return nil
}

func (scope InterruptedPostgresReplicationProtectedSourceTLSRetirement) validProtectedSourceTLSRetired(
	actor workexecution.Identity, retired change.PostgresReplicationProtectedSourceTLSRetired, at time.Time,
) bool {
	grant := scope.TLSRetirement
	grant.Replay = actor != grant.Actor || !retired.Observation.ObservedAt.Before(grant.ExpiresAt)
	return retired.Validate(
		scope.Forward,
		scope.Receipt,
		scope.Install,
		scope.Reload,
		scope.RoleRetirement,
		grant,
		actor,
	) == nil &&
		freshPostgresReplicationStandbyObservation(retired.Observation.ObservedAt, grant.AdmittedAt, at)
}
