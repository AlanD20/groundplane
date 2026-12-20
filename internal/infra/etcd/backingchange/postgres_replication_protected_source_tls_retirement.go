package backingchange

import (
	"context"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

const postgresReplicationProtectedSourceTLSRetirementKind = "backing-change-postgres-replication-protected-source-tls-retirement"

type postgresReplicationProtectedSourceTLSRetirementBinding struct {
	Role                   postgresReplicationProtectedSourceRoleRetirementBinding `json:"role"`
	RoleRetirementRevision int64                                                   `json:"role_retirement_revision"`
	RoleRetirementEvidence workexecution.Input                                     `json:"role_retirement_evidence"`
	RoleRetiredRevision    int64                                                   `json:"role_retired_revision"`
	RoleRetiredEvidence    workexecution.Input                                     `json:"role_retired_evidence"`
}

type storedPostgresReplicationProtectedSourceTLSRetirement struct {
	Binding          postgresReplicationProtectedSourceTLSRetirementBinding `json:"binding"`
	ExecutorRevision int64                                                  `json:"executor_revision"`
	AdmittedAt       time.Time                                              `json:"admitted_at"`
	ExpiresAt        time.Time                                              `json:"expires_at"`
}

type InterruptedPostgresReplicationProtectedSourceTLSRetirement struct {
	InterruptedPostgresReplicationProtectedSourceRoleRetirement
	TLSRetirement               change.PostgresReplicationProtectedSourceTLSRetirementGrant
	TLSRetirementEvidence       workexecution.Input
	TLSRetired                  change.PostgresReplicationProtectedSourceTLSRetired
	TLSRetiredRevision          int64
	TLSRetiredEvidence          workexecution.Input
	TLSRetiredRecordedAt        time.Time
	TLSRetryPrior               change.PostgresReplicationProtectedSourceTLSRetirementGrant
	TLSRetryPriorRevision       int64
	TLSRetryPriorEvidence       workexecution.Input
	TLSRetryObservation         change.PostgresReplicationProtectedSourceTLSRetirementRetryObservation
	TLSRetryObservationRevision int64
	TLSRetryObservationEvidence workexecution.Input
}

type PreparedInterruptedPostgresReplicationProtectedSourceTLSRetirement struct {
	Change         workqueue.Change
	Grant          change.PostgresReplicationProtectedSourceTLSRetirementGrant
	Evidence       workexecution.Input
	ReplayRevision int64
}

func postgresReplicationProtectedSourceTLSRetirementKey(workID string) string {
	return StateKey(workID) + "/postgres-replication-protected-source-tls-retirement"
}

// ReadInterruptedPostgresReplicationProtectedSourceTLSRetirement reopens the
// verified role absence and the exact TLS retirement history.
func (repository *Repository) ReadInterruptedPostgresReplicationProtectedSourceTLSRetirement(
	ctx context.Context, ref AttemptRef, revision int64, actor workexecution.Identity, at time.Time,
) (InterruptedPostgresReplicationProtectedSourceTLSRetirement, error) {
	var zero InterruptedPostgresReplicationProtectedSourceTLSRetirement
	role, err := repository.ReadInterruptedPostgresReplicationProtectedSourceRoleRetirement(
		ctx,
		ref,
		revision,
		actor,
		at,
	)
	if err != nil {
		return zero, err
	}
	return repository.readProtectedSourceTLSRetirementFromRole(ctx, ref, revision, role, at)
}

func (repository *Repository) readProtectedSourceTLSRetirementFromRole(
	ctx context.Context,
	ref AttemptRef,
	revision int64,
	role InterruptedPostgresReplicationProtectedSourceRoleRetirement,
	at time.Time,
) (InterruptedPostgresReplicationProtectedSourceTLSRetirement, error) {
	var zero InterruptedPostgresReplicationProtectedSourceTLSRetirement
	if role.RoleRetirement.Revision <= 0 || role.RoleRetiredRevision <= role.RoleRetirement.Revision ||
		role.RoleRetiredEvidence.Validate() != nil || role.RoleRetirementEvidence.Validate() != nil {
		return zero, invalidPostgresReplicationProtectedSourceTLSRetirement()
	}
	key, retiredKey := postgresReplicationProtectedSourceTLSRetirementKey(
		ref.WorkID,
	), postgresReplicationProtectedSourceTLSRetiredKey(
		ref.WorkID,
	)
	rows, err := repository.readExact(ctx, revision, key, retiredKey)
	if err != nil {
		return zero, err
	}
	defer keyvalue.ClearValues(rows)
	scope := InterruptedPostgresReplicationProtectedSourceTLSRetirement{
		InterruptedPostgresReplicationProtectedSourceRoleRetirement: role,
	}
	if rows[0] != nil {
		if err := scope.openProtectedSourceTLSRetirement(ref, revision, rows[0], at); err != nil {
			return zero, err
		}
	}
	scope.Conditions, err = scope.replicationCleanupRecordGuard(scope.Conditions, key, rows[0])
	if err != nil {
		return zero, err
	}
	if err := repository.readProtectedSourceTLSRetirementRetryHistory(ctx, ref, revision, &scope, at); err != nil {
		return zero, err
	}
	if rows[1] != nil {
		if err := scope.openProtectedSourceTLSRetired(ref, revision, rows[1], at); err != nil {
			return zero, err
		}
	}
	scope.Conditions, err = scope.replicationCleanupRecordGuard(scope.Conditions, retiredKey, rows[1])
	return scope, err
}

func (scope *InterruptedPostgresReplicationProtectedSourceTLSRetirement) openProtectedSourceTLSRetirement(
	ref AttemptRef, revision int64, row *keyvalue.KeyValue, at time.Time,
) error {
	key := postgresReplicationProtectedSourceTLSRetirementKey(ref.WorkID)
	saved, err := decode[storedPostgresReplicationProtectedSourceTLSRetirement](
		postgresReplicationProtectedSourceTLSRetirementKind, row, key, revision)
	actor := saved.Binding.Role.Source.Actor
	expected := scope.protectedSourceTLSRetirementBinding(ref, actor)
	if err != nil || row.Version != 1 || row.ModRevision <= scope.RoleRetiredRevision || saved.Binding != expected ||
		!validBridgeRetirementActor(ref.Executor, scope.Replacement, actor) ||
		!validBridgeRetirementActor(ref.Executor, actor, scope.RoleRetired.Actor) ||
		saved.ExecutorRevision <= max(scope.Install.Revision, scope.SourceReceiptRevision) ||
		saved.ExecutorRevision >= row.ModRevision || saved.ExecutorRevision > scope.executorRevision ||
		actor != scope.RoleRetired.Actor && saved.ExecutorRevision <= scope.RoleRetiredRevision ||
		saved.AdmittedAt.Before(
			scope.RoleRetiredRecordedAt,
		) || saved.AdmittedAt.Before(scope.RoleRetirement.ExpiresAt) ||
		saved.AdmittedAt.After(at) ||
		actor != scope.Replacement && at.Before(saved.ExpiresAt) ||
		!saved.ExpiresAt.Equal(saved.AdmittedAt.Add(change.PostgresReplicationProtectedSourceTLSRetirementWindow)) {
		return invalidPostgresReplicationProtectedSourceTLSRetirement()
	}
	scope.TLSRetirement = change.PostgresReplicationProtectedSourceTLSRetirementGrant{
		RoleRetired: scope.RoleRetired, RoleRetiredRevision: scope.RoleRetiredRevision, RoleRetiredEvidence: scope.RoleRetiredEvidence,
		Actor: actor, Revision: row.ModRevision, AdmittedAt: saved.AdmittedAt, ExpiresAt: saved.ExpiresAt, Replay: true,
	}
	if scope.TLSRetirement.Validate(
		scope.Forward,
		scope.Receipt,
		scope.Install,
		scope.Reload,
		scope.RoleRetirement,
		scope.Replacement,
	) != nil {
		return invalidPostgresReplicationProtectedSourceTLSRetirement()
	}
	scope.TLSRetirementEvidence = evidence(row.Value, scope.Cutover.Plan)
	return nil
}

// PrepareInterruptedPostgresReplicationProtectedSourceTLSRetirement issues
// one bounded authorization for the exact journal. Replay preserves the
// original authority and only allows exact pending reclaim or readback.
func (repository *Repository) PrepareInterruptedPostgresReplicationProtectedSourceTLSRetirement(
	ctx context.Context,
	ref AttemptRef,
	revision int64,
	actor workexecution.Identity,
	roleRetiredRevision int64,
	at time.Time,
) (PreparedInterruptedPostgresReplicationProtectedSourceTLSRetirement, error) {
	var zero PreparedInterruptedPostgresReplicationProtectedSourceTLSRetirement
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
	if roleRetiredRevision != scope.RoleRetiredRevision || at.Before(scope.RoleRetiredRecordedAt) ||
		at.Before(scope.RoleRetirement.ExpiresAt) ||
		len(scope.Conditions)+1 > scope.replicationCleanupGuardLimit() {
		return zero, invalidPostgresReplicationProtectedSourceTLSRetirement()
	}
	result := PreparedInterruptedPostgresReplicationProtectedSourceTLSRetirement{
		Change: workqueue.Change{Conditions: scope.Conditions},
	}
	if scope.TLSRetirement.Revision > 0 {
		result.Grant, result.Evidence, result.ReplayRevision = scope.TLSRetirement, scope.TLSRetirementEvidence, scope.TLSRetirement.Revision
		return result, nil
	}
	grant := change.PostgresReplicationProtectedSourceTLSRetirementGrant{
		RoleRetired: scope.RoleRetired, RoleRetiredRevision: scope.RoleRetiredRevision, RoleRetiredEvidence: scope.RoleRetiredEvidence,
		Actor: actor, AdmittedAt: at, ExpiresAt: at.Add(change.PostgresReplicationProtectedSourceTLSRetirementWindow),
	}
	prospective := grant
	prospective.Revision = revision + 1
	if prospective.Validate(
		scope.Forward,
		scope.Receipt,
		scope.Install,
		scope.Reload,
		scope.RoleRetirement,
		actor,
	) != nil {
		return zero, invalidPostgresReplicationProtectedSourceTLSRetirement()
	}
	raw, err := encode(
		postgresReplicationProtectedSourceTLSRetirementKind,
		storedPostgresReplicationProtectedSourceTLSRetirement{
			Binding:          scope.protectedSourceTLSRetirementBinding(ref, actor),
			ExecutorRevision: scope.executorRevision,
			AdmittedAt:       at,
			ExpiresAt:        grant.ExpiresAt,
		},
	)
	if err != nil {
		return zero, err
	}
	result.Grant, result.Evidence = grant, evidence(raw, scope.Cutover.Plan)
	result.Change.Mutations = []keyvalue.Mutation{{
		Type: keyvalue.MutationPut, Key: postgresReplicationProtectedSourceTLSRetirementKey(ref.WorkID), Value: raw,
	}}
	return result, nil
}

func (scope InterruptedPostgresReplicationProtectedSourceTLSRetirement) protectedSourceTLSRetirementBinding(
	ref AttemptRef, actor workexecution.Identity,
) postgresReplicationProtectedSourceTLSRetirementBinding {
	return postgresReplicationProtectedSourceTLSRetirementBinding{
		Role: scope.protectedSourceRoleRetirementBinding(
			ref,
			actor,
		), RoleRetirementRevision: scope.RoleRetirement.Revision,
		RoleRetirementEvidence: scope.RoleRetirementEvidence, RoleRetiredRevision: scope.RoleRetiredRevision, RoleRetiredEvidence: scope.RoleRetiredEvidence,
	}
}

func invalidPostgresReplicationProtectedSourceTLSRetirement() error {
	return conflict(
		"PostgreSQL protected source TLS retirement requires the verified role absence and exact original journal authority",
	)
}
