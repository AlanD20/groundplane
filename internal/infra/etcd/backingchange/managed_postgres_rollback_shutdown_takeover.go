package backingchange

import (
	"context"
	"strconv"
	"time"

	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/recordcodec"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

const managedPostgresRollbackShutdownTakeoverKind = "backing-change-managed-postgres-rollback-shutdown-takeover"

type PreparedManagedPostgresRollbackShutdownTakeover struct {
	PreparedReceipt
	Attempt    workexecution.Attempt
	Assignment executionplan.ManagedPostgresRollbackAssignment
	Admission  executionplan.ManagedPostgresRollbackFenceAdmission
	Scope      executionplan.ManagedPostgresRollbackShutdownTakeoverScope
}

func managedPostgresRollbackShutdownTakeoverKey(workID string, actor workexecution.Identity) string {
	return managedPostgresRollbackStateKey(
		workID,
	) + "/shutdown-takeover/" + actor.AgentID + "/" + strconv.FormatUint(
		actor.Generation,
		10,
	)
}

func (repository *Repository) PrepareManagedPostgresRollbackShutdownTakeover(
	ctx context.Context,
	view workqueue.ResumeView,
	actor workexecution.Identity,
	at time.Time,
) (PreparedManagedPostgresRollbackShutdownTakeover, error) {
	var zero PreparedManagedPostgresRollbackShutdownTakeover
	if view.Checkpoint.Record != nil {
		return zero, conflict("Managed PostgreSQL rollback shutdown takeover requires the pre-checkpoint attempt")
	}
	bound, err := repository.readManagedPostgresRollbackRecoveryAttempt(
		ctx,
		view,
		actor,
		managedPostgresRollbackFencedRecoveryAccess,
	)
	if err != nil {
		return zero, err
	}
	defer clearManagedPostgresRollbackSource(&bound.source)
	ref, revision := postgresRollbackResultRef(view), view.Work.ReadRevision
	rows, err := repository.readExact(
		ctx,
		revision,
		managedPostgresRollbackFenceActionKey(ref.WorkID, PostgresFenceDisableRestart),
	)
	if err != nil {
		return zero, err
	}
	defer keyvalue.ClearValues(rows)
	if rows[0] == nil {
		return zero, nil
	}
	closure, guards, err := repository.readManagedPostgresRollbackShutdownTakeoverPhase(ctx, ref, revision, bound, view)
	if err != nil || closure.actions.ShutdownRevision != 0 {
		return zero, err
	}
	prepared, err := repository.prepareManagedPostgresRollbackShutdownTakeover(
		ctx,
		ref,
		revision,
		actor,
		closure,
		guards,
		at,
	)
	if err != nil {
		return zero, err
	}
	prepared.Attempt, prepared.Admission = view.Attempt.Attempt, managedPostgresRollbackFencedReadbackAdmission(closure)
	prepared.Assignment, err = repository.managedPostgresRollbackPreflightDelivery(ctx, ref, revision, bound)
	if err != nil {
		keyvalue.ClearMutationValues(prepared.Change.Mutations)
		return zero, err
	}
	return prepared, nil
}

func (repository *Repository) PrepareManagedPostgresRollbackShutdownTakeoverDispatch(
	ctx context.Context,
	view workqueue.ResumeView,
	scope executionplan.ManagedPostgresRollbackShutdownTakeoverScope,
	at time.Time,
) (PreparedReceipt, error) {
	var zero PreparedReceipt
	if view.Checkpoint.Record != nil || !recordcodec.IsCanonicalUTC(at) {
		return zero, conflict("Managed PostgreSQL rollback shutdown dispatch requires the pre-checkpoint attempt")
	}
	actor := scope.Recovery.Actor
	bound, err := repository.readManagedPostgresRollbackRecoveryAttempt(
		ctx,
		view,
		actor,
		managedPostgresRollbackFencedRecoveryAccess,
	)
	if err != nil {
		return zero, err
	}
	defer clearManagedPostgresRollbackSource(&bound.source)
	ref, revision := postgresRollbackResultRef(view), view.Work.ReadRevision
	closure, guards, err := repository.readManagedPostgresRollbackShutdownTakeoverPhase(ctx, ref, revision, bound, view)
	if err != nil {
		return zero, err
	}
	if closure.actions.ShutdownRevision != 0 {
		if closure.actions.ShutdownTakeover == nil || *closure.actions.ShutdownTakeover != scope ||
			at.Before(closure.actions.ShutdownAt) {
			return zero, conflict("Managed PostgreSQL rollback shutdown differs from its committed takeover")
		}
		return PreparedReceipt{
			Change:         workqueue.Change{Conditions: guards},
			ReplayRevision: closure.actions.ShutdownRevision,
		}, nil
	}
	if at.Before(scope.Recovery.AdmittedAt) || !at.Before(scope.Recovery.ExpiresAt) {
		return zero, conflict("Managed PostgreSQL rollback shutdown takeover lease has closed")
	}
	lease, err := repository.prepareManagedPostgresRollbackShutdownTakeover(
		ctx,
		ref,
		revision,
		actor,
		closure,
		guards,
		at,
	)
	if err != nil {
		return zero, err
	}
	defer keyvalue.ClearMutationValues(lease.Change.Mutations)
	if lease.ReplayRevision == 0 || lease.Scope != scope {
		return zero, conflict("Managed PostgreSQL rollback shutdown does not match the admitted lease")
	}
	snapshot, err := repository.managedPostgresRollbackPreflightDelivery(ctx, ref, revision, bound)
	if err != nil {
		return zero, err
	}
	if err := executionplan.ValidateManagedPostgresRollbackShutdownTakeover(view.Attempt.Attempt, snapshot, managedPostgresRollbackFencedReadbackAdmission(closure), scope); err != nil {
		return zero, err
	}
	record := storedManagedPostgresRollbackFenceAction{Attempt: ref, RecordedAt: at, Takeover: &scope,
		Request: ManagedPostgresRollbackFenceActionRequest{
			GrantRevision: closure.grant.revision,
			Effect:        closure.grant.record.Effect,
			Action:        PostgresFenceRequestShutdown,
		}}
	write, err := prepareManagedPostgresRollbackMutation(
		lease.Change.Conditions,
		managedPostgresRollbackFenceActionKey(
			ref.WorkID,
			PostgresFenceRequestShutdown,
		),
		managedPostgresRollbackFenceActionKind,
		record,
	)
	if err != nil {
		return zero, err
	}
	return PreparedReceipt{Change: write}, nil
}

func (repository *Repository) readManagedPostgresRollbackShutdownTakeoverPhase(
	ctx context.Context,
	ref AttemptRef,
	revision int64,
	bound managedPostgresRollbackAssignment,
	view workqueue.ResumeView,
) (managedPostgresRollbackFenceClosure, []keyvalue.Condition, error) {
	var zero managedPostgresRollbackFenceClosure
	grant, err := repository.readManagedPostgresRollbackFence(ctx, ref, revision, bound, time.Time{})
	if err != nil {
		return zero, nil, err
	}
	actions, err := repository.readManagedPostgresRollbackFenceActions(ctx, ref, revision, grant)
	if err != nil {
		return zero, nil, err
	}
	if actions.DisabledRevision <= grant.revision {
		return zero, nil, conflict(
			"Managed PostgreSQL rollback shutdown takeover requires the recorded restart exclusion",
		)
	}
	guards := append(grant.conditions, actions.Conditions...)
	guards, err = repository.managedPostgresRollbackRecoveryConditions(ctx, view, guards)
	if err != nil {
		return zero, nil, err
	}
	guards = append(guards, keyvalue.Condition{Key: managedPostgresRollbackFencedKey(ref.WorkID)})
	return managedPostgresRollbackFenceClosure{grant: grant, actions: actions}, guards, nil
}

func (repository *Repository) prepareManagedPostgresRollbackShutdownTakeover(
	ctx context.Context,
	ref AttemptRef,
	revision int64,
	actor workexecution.Identity,
	closure managedPostgresRollbackFenceClosure,
	guards []keyvalue.Condition,
	at time.Time,
) (PreparedManagedPostgresRollbackShutdownTakeover, error) {
	var zero PreparedManagedPostgresRollbackShutdownTakeover
	if closure.actions.ShutdownRevision != 0 {
		return zero, conflict("Managed PostgreSQL rollback shutdown takeover requires an unused admission")
	}
	key := managedPostgresRollbackShutdownTakeoverKey(ref.WorkID, actor)
	lease := managedPostgresRollbackShutdownTakeoverLease(ref, actor, closure.grant, closure.actions.DisabledRevision)
	write, recovery, err := repository.prepareManagedPostgresRollbackTakeoverLease(
		ctx,
		revision,
		key,
		managedPostgresRollbackShutdownTakeoverKind,
		managedPostgresRollbackFenceActionKey(
			ref.WorkID,
			PostgresFenceDisableRestart,
		),
		managedPostgresRollbackFenceActionKey(ref.WorkID, PostgresFenceRequestShutdown),
		lease,
		closure.actions.DisabledRevision,
		closure.actions.DisabledAt,
		guards,
		at,
	)
	if err != nil {
		return zero, err
	}
	return PreparedManagedPostgresRollbackShutdownTakeover{
		PreparedReceipt: write,
		Scope: executionplan.ManagedPostgresRollbackShutdownTakeoverScope{
			Recovery: recovery, GrantRevision: closure.grant.revision, PreflightRevision: closure.grant.record.PreflightRevision,
			DisabledRevision: closure.actions.DisabledRevision, DisabledAdmittedAt: closure.actions.DisabledAt,
		},
	}, nil
}

func managedPostgresRollbackShutdownTakeoverLease(
	ref AttemptRef,
	actor workexecution.Identity,
	grant managedPostgresRollbackFence,
	disabledRevision int64,
) storedManagedPostgresRollbackTakeover {
	return storedManagedPostgresRollbackTakeover{Attempt: ref, Actor: actor, GrantRevision: disabledRevision,
		CheckpointRevision: grant.record.PreflightRevision, CheckpointProof: grant.record.PreflightProof}
}

func (repository *Repository) verifyManagedPostgresRollbackShutdownTakeoverDispatch(
	ctx context.Context,
	ref AttemptRef,
	revision, shutdownRevision int64,
	grant managedPostgresRollbackFence,
	disabledRevision int64,
	disabledAt time.Time,
	shutdown storedManagedPostgresRollbackFenceAction,
) (keyvalue.Condition, error) {
	var zero keyvalue.Condition
	scope := *shutdown.Takeover
	recovery, actor := scope.Recovery, scope.Recovery.Actor
	if actor.Validate() != nil || actor.Executor != workexecution.Agent || actor.HostID != ref.Executor.HostID ||
		actor.Generation <= ref.Executor.Generation || scope.GrantRevision != grant.revision || scope.PreflightRevision != grant.record.PreflightRevision ||
		scope.DisabledRevision != disabledRevision || !scope.DisabledAdmittedAt.Equal(disabledAt) ||
		recovery.Revision >= shutdownRevision || shutdown.RecordedAt.Before(recovery.AdmittedAt) || !shutdown.RecordedAt.Before(recovery.ExpiresAt) {
		return zero, conflict("Managed PostgreSQL rollback shutdown has no matching replacement lease")
	}
	key := managedPostgresRollbackShutdownTakeoverKey(ref.WorkID, actor)
	rows, err := repository.readExact(ctx, revision, key)
	if err != nil {
		return zero, err
	}
	defer keyvalue.ClearValues(rows)
	expected := managedPostgresRollbackShutdownTakeoverLease(ref, actor, grant, disabledRevision)
	saved, err := openManagedPostgresRollbackTakeover(
		rows[0],
		key,
		managedPostgresRollbackShutdownTakeoverKind,
		revision,
		expected,
		disabledRevision,
		disabledAt,
	)
	if err != nil || rows[0].ModRevision != recovery.Revision ||
		!saved.AdmittedAt.Equal(recovery.AdmittedAt) || !saved.ExpiresAt.Equal(recovery.ExpiresAt) {
		return zero, conflict("Managed PostgreSQL rollback shutdown differs from the durable takeover lease")
	}
	return keyvalue.Condition{Key: key, ModRevision: recovery.Revision}, nil
}
