package backingchange

import (
	"context"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

const postgresReplicationProtectedSourceRoleRetirementKind = "backing-change-postgres-replication-protected-source-role-retirement"

type postgresReplicationProtectedSourceRoleRetirementBinding struct {
	Source           postgresReplicationProtectedSourceRecoveryBinding `json:"source"`
	ReloadRevision   int64                                             `json:"reload_revision"`
	ReloadEvidence   workexecution.Input                               `json:"reload_evidence"`
	ReloadedRevision int64                                             `json:"reloaded_revision"`
	ReloadedEvidence workexecution.Input                               `json:"reloaded_evidence"`
}

type storedPostgresReplicationProtectedSourceRoleRetirement struct {
	Binding          postgresReplicationProtectedSourceRoleRetirementBinding `json:"binding"`
	ExecutorRevision int64                                                   `json:"executor_revision"`
	AdmittedAt       time.Time                                               `json:"admitted_at"`
	ExpiresAt        time.Time                                               `json:"expires_at"`
}

type InterruptedPostgresReplicationProtectedSourceRoleRetirement struct {
	InterruptedPostgresReplicationProtectedSourceReload
	RoleRetirement               change.PostgresReplicationProtectedSourceRoleRetirementGrant
	RoleRetirementEvidence       workexecution.Input
	RoleRetryPrior               change.PostgresReplicationProtectedSourceRoleRetirementGrant
	RoleRetryPriorRevision       int64
	RoleRetryPriorEvidence       workexecution.Input
	RoleRetryObservation         change.PostgresReplicationProtectedSourceRoleRetirementRecoveryObservation
	RoleRetryObservationRevision int64
	RoleRetryObservationEvidence workexecution.Input
	RoleRetired                  change.PostgresReplicationProtectedSourceRoleRetired
	RoleRetiredRevision          int64
	RoleRetiredEvidence          workexecution.Input
	RoleRetiredRecordedAt        time.Time
}

type PreparedInterruptedPostgresReplicationProtectedSourceRoleRetirement struct {
	Change         workqueue.Change
	Grant          change.PostgresReplicationProtectedSourceRoleRetirementGrant
	Evidence       workexecution.Input
	ReplayRevision int64
}

func postgresReplicationProtectedSourceRoleRetirementKey(workID string) string {
	return StateKey(workID) + "/postgres-replication-protected-source-role-retirement"
}

// ReadInterruptedPostgresReplicationProtectedSourceRoleRetirement reopens the
// verified reload and the exact role retirement history. A consumed grant
// supplies readback authority only.
func (repository *Repository) ReadInterruptedPostgresReplicationProtectedSourceRoleRetirement(
	ctx context.Context, ref AttemptRef, revision int64, actor workexecution.Identity, at time.Time,
) (InterruptedPostgresReplicationProtectedSourceRoleRetirement, error) {
	var zero InterruptedPostgresReplicationProtectedSourceRoleRetirement
	reload, err := repository.ReadInterruptedPostgresReplicationProtectedSourceReload(ctx, ref, revision, actor, at)
	if err != nil {
		return zero, err
	}
	return repository.readProtectedSourceRoleRetirementFromReload(ctx, ref, revision, reload, at)
}

func (repository *Repository) readProtectedSourceRoleRetirementFromReload(
	ctx context.Context,
	ref AttemptRef,
	revision int64,
	reload InterruptedPostgresReplicationProtectedSourceReload,
	at time.Time,
) (InterruptedPostgresReplicationProtectedSourceRoleRetirement, error) {
	var zero InterruptedPostgresReplicationProtectedSourceRoleRetirement
	if reload.Reload.Revision <= 0 || reload.ReloadedRevision <= reload.Reload.Revision ||
		reload.ReloadedEvidence.Validate() != nil || reload.ReloadEvidence.Validate() != nil {
		return zero, invalidPostgresReplicationProtectedSourceRoleRetirement()
	}
	key, retiredKey := postgresReplicationProtectedSourceRoleRetirementKey(
		ref.WorkID,
	), postgresReplicationProtectedSourceRoleRetiredKey(
		ref.WorkID,
	)
	rows, err := repository.readExact(ctx, revision, key, retiredKey)
	if err != nil {
		return zero, err
	}
	defer keyvalue.ClearValues(rows)
	scope := InterruptedPostgresReplicationProtectedSourceRoleRetirement{
		InterruptedPostgresReplicationProtectedSourceReload: reload,
	}
	if rows[0] != nil {
		if err := scope.openProtectedSourceRoleRetirement(ref, revision, rows[0], at); err != nil {
			return zero, err
		}
	}
	scope.Conditions, err = scope.replicationCleanupRecordGuard(scope.Conditions, key, rows[0])
	if err != nil {
		return zero, err
	}
	if err := repository.readProtectedSourceRoleRetirementRetryHistory(ctx, ref, revision, &scope, at); err != nil {
		return zero, err
	}
	if rows[1] != nil {
		if err := scope.openProtectedSourceRoleRetired(ref, revision, rows[1], at); err != nil {
			return zero, err
		}
	}
	scope.Conditions, err = scope.replicationCleanupRecordGuard(scope.Conditions, retiredKey, rows[1])
	return scope, err
}

func (scope *InterruptedPostgresReplicationProtectedSourceRoleRetirement) openProtectedSourceRoleRetirement(
	ref AttemptRef, revision int64, row *keyvalue.KeyValue, at time.Time,
) error {
	key := postgresReplicationProtectedSourceRoleRetirementKey(ref.WorkID)
	saved, err := decode[storedPostgresReplicationProtectedSourceRoleRetirement](
		postgresReplicationProtectedSourceRoleRetirementKind, row, key, revision)
	expected := scope.protectedSourceRoleRetirementBinding(ref, saved.Binding.Source.Actor)
	actor := saved.Binding.Source.Actor
	if err != nil || row.Version != 1 || row.ModRevision <= scope.ReloadedRevision || saved.Binding != expected ||
		!validBridgeRetirementActor(ref.Executor, scope.Replacement, actor) ||
		!validBridgeRetirementActor(ref.Executor, actor, scope.Reloaded.Actor) ||
		saved.ExecutorRevision <= max(scope.Install.Revision, scope.SourceReceiptRevision) ||
		saved.ExecutorRevision >= row.ModRevision || saved.ExecutorRevision > scope.executorRevision ||
		actor != scope.Reloaded.Actor && saved.ExecutorRevision <= scope.ReloadedRevision ||
		saved.AdmittedAt.Before(scope.ReloadedRecordedAt) || saved.AdmittedAt.After(at) ||
		actor != scope.Replacement && at.Before(saved.ExpiresAt) ||
		!saved.ExpiresAt.Equal(saved.AdmittedAt.Add(change.PostgresReplicationProtectedSourceRoleRetirementWindow)) {
		return invalidPostgresReplicationProtectedSourceRoleRetirement()
	}
	scope.RoleRetirement = change.PostgresReplicationProtectedSourceRoleRetirementGrant{
		Reloaded: scope.Reloaded, ReloadedRevision: scope.ReloadedRevision, ReloadedEvidence: scope.ReloadedEvidence,
		Actor: actor, Revision: row.ModRevision, AdmittedAt: saved.AdmittedAt, ExpiresAt: saved.ExpiresAt, Replay: true,
	}
	if scope.RoleRetirement.Validate(
		scope.Forward,
		scope.Receipt,
		scope.Install,
		scope.Reload,
		scope.Replacement,
	) != nil {
		return invalidPostgresReplicationProtectedSourceRoleRetirement()
	}
	scope.RoleRetirementEvidence = evidence(row.Value, scope.Cutover.Plan)
	return nil
}

// PrepareInterruptedPostgresReplicationProtectedSourceRoleRetirement grants
// one bounded DROP for the exact marked role, or readback when it was absent.
// The host must reattest the role state before any possible effect.
func (repository *Repository) PrepareInterruptedPostgresReplicationProtectedSourceRoleRetirement(
	ctx context.Context,
	ref AttemptRef,
	revision int64,
	actor workexecution.Identity,
	reloadedRevision int64,
	at time.Time,
) (PreparedInterruptedPostgresReplicationProtectedSourceRoleRetirement, error) {
	var zero PreparedInterruptedPostgresReplicationProtectedSourceRoleRetirement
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
	if reloadedRevision != scope.ReloadedRevision || at.Before(scope.ReloadedRecordedAt) ||
		len(scope.Conditions)+1 > scope.replicationCleanupGuardLimit() {
		return zero, invalidPostgresReplicationProtectedSourceRoleRetirement()
	}
	result := PreparedInterruptedPostgresReplicationProtectedSourceRoleRetirement{
		Change: workqueue.Change{Conditions: scope.Conditions},
	}
	if scope.RoleRetirement.Revision != 0 {
		result.Grant, result.Evidence, result.ReplayRevision = scope.RoleRetirement, scope.RoleRetirementEvidence, scope.RoleRetirement.Revision
		return result, nil
	}
	grant := change.PostgresReplicationProtectedSourceRoleRetirementGrant{
		Reloaded: scope.Reloaded, ReloadedRevision: scope.ReloadedRevision, ReloadedEvidence: scope.ReloadedEvidence,
		Actor: actor, AdmittedAt: at, ExpiresAt: at.Add(change.PostgresReplicationProtectedSourceRoleRetirementWindow),
	}
	prospective := grant
	prospective.Revision = revision + 1
	if prospective.Validate(scope.Forward, scope.Receipt, scope.Install, scope.Reload, actor) != nil {
		return zero, invalidPostgresReplicationProtectedSourceRoleRetirement()
	}
	raw, err := encode(
		postgresReplicationProtectedSourceRoleRetirementKind,
		storedPostgresReplicationProtectedSourceRoleRetirement{
			Binding:          scope.protectedSourceRoleRetirementBinding(ref, actor),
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
		Type: keyvalue.MutationPut, Key: postgresReplicationProtectedSourceRoleRetirementKey(ref.WorkID), Value: raw,
	}}
	return result, nil
}

func (scope InterruptedPostgresReplicationProtectedSourceRoleRetirement) protectedSourceRoleRetirementBinding(
	ref AttemptRef, actor workexecution.Identity,
) postgresReplicationProtectedSourceRoleRetirementBinding {
	source := scope.protectedSourceRecoveryBinding(ref)
	source.Actor = actor
	return postgresReplicationProtectedSourceRoleRetirementBinding{Source: source,
		ReloadRevision: scope.Reload.Revision, ReloadEvidence: scope.ReloadEvidence,
		ReloadedRevision: scope.ReloadedRevision, ReloadedEvidence: scope.ReloadedEvidence}
}

func invalidPostgresReplicationProtectedSourceRoleRetirement() error {
	return conflict(
		"PostgreSQL protected source role retirement requires its exact verified reload, restricted role and current replacement",
	)
}
