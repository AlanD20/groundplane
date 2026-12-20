package backingchange

import (
	"context"
	"slices"
	"strconv"
	"time"

	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/recordcodec"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

const managedPostgresRollbackSwitchTakeoverKind = "backing-change-managed-postgres-rollback-switch-takeover"

type PreparedManagedPostgresRollbackSwitchTakeover struct {
	PreparedReceipt
	Attempt    workexecution.Attempt
	Assignment executionplan.ManagedPostgresRollbackAssignment
	Artifact   []byte
	Scope      executionplan.ManagedPostgresRollbackSwitchTakeoverScope
}

func managedPostgresRollbackSwitchTakeoverKey(workID string, actor workexecution.Identity) string {
	return managedPostgresRollbackStateKey(
		workID,
	) + "/switch-takeover/" + actor.AgentID + "/" + strconv.FormatUint(
		actor.Generation,
		10,
	)
}

func (repository *Repository) PrepareManagedPostgresRollbackSwitchTakeover(
	ctx context.Context,
	view workqueue.ResumeView,
	actor workexecution.Identity,
	at time.Time,
) (PreparedManagedPostgresRollbackSwitchTakeover, error) {
	var zero PreparedManagedPostgresRollbackSwitchTakeover
	if view.Checkpoint.Record == nil || view.Checkpoint.Record.Sequence != 3 {
		return zero, conflict("Managed PostgreSQL rollback switch takeover requires the committed original Start")
	}
	bound, err := repository.readManagedPostgresRollbackRecoveryAttempt(
		ctx,
		view,
		actor,
		managedPostgresRollbackSwitchRecoveryAccess,
	)
	if err != nil {
		return zero, err
	}
	defer clearManagedPostgresRollbackSource(&bound.source)
	ref, revision := postgresRollbackResultRef(view), view.Work.ReadRevision
	started, authorization, err := repository.readManagedPostgresRollbackSwitchPhase(ctx, ref, revision, bound)
	if err != nil || authorization.dispatchRevision != 0 {
		return zero, err
	}
	artifact := bound.source.OriginalApplied.ComposeArtifact
	if len(artifact) == 0 || managedRollbackArtifactSHA(artifact) != started.delivery.Original.PrimaryArtifactSHA256 {
		return zero, conflict("Managed PostgreSQL rollback switch takeover has no exact retained artifact")
	}
	guards, err := repository.managedPostgresRollbackRecoveryConditions(ctx, view, authorization.conditions)
	if err != nil {
		return zero, err
	}
	prepared, err := repository.prepareManagedPostgresRollbackSwitchTakeover(
		ctx,
		ref,
		revision,
		actor,
		started,
		authorization,
		guards,
		at,
	)
	if err != nil {
		return zero, err
	}
	prepared.Attempt, prepared.Assignment, prepared.Artifact = view.Attempt.Attempt, started.delivery, slices.Clone(
		artifact,
	)
	return prepared, nil
}

func (repository *Repository) PrepareManagedPostgresRollbackSwitchTakeoverDispatch(
	ctx context.Context,
	view workqueue.ResumeView,
	scope executionplan.ManagedPostgresRollbackSwitchTakeoverScope,
	startedRevision int64,
	startedProof workexecution.Input,
	at time.Time,
) (PreparedReceipt, error) {
	var zero PreparedReceipt
	if view.Checkpoint.Record == nil || view.Checkpoint.Record.Sequence != 3 || !recordcodec.IsCanonicalUTC(at) {
		return zero, conflict(
			"Managed PostgreSQL rollback switch takeover dispatch requires the committed original Start",
		)
	}
	actor := scope.Recovery.Actor
	bound, err := repository.readManagedPostgresRollbackRecoveryAttempt(
		ctx,
		view,
		actor,
		managedPostgresRollbackSwitchRecoveryAccess,
	)
	if err != nil {
		return zero, err
	}
	defer clearManagedPostgresRollbackSource(&bound.source)
	ref, revision := postgresRollbackResultRef(view), view.Work.ReadRevision
	started, authorization, err := repository.readManagedPostgresRollbackSwitchPhase(ctx, ref, revision, bound)
	if err != nil {
		return zero, err
	}
	if started.delivery.StartedRevision != startedRevision || started.delivery.StartedProof != startedProof {
		return zero, conflict("Managed PostgreSQL rollback switch takeover differs from its original Start")
	}
	guards, err := repository.managedPostgresRollbackRecoveryConditions(ctx, view, authorization.conditions)
	if err != nil {
		return zero, err
	}
	if authorization.dispatchRevision != 0 {
		if authorization.dispatch.Takeover == nil || *authorization.dispatch.Takeover != scope ||
			at.Before(authorization.dispatch.RecordedAt) {
			return zero, conflict("Managed PostgreSQL rollback switch dispatch differs from its committed takeover")
		}
		return PreparedReceipt{
			Change:         workqueue.Change{Conditions: guards},
			ReplayRevision: authorization.dispatchRevision,
		}, nil
	}
	if at.Before(scope.Recovery.AdmittedAt) || !at.Before(scope.Recovery.ExpiresAt) {
		return zero, conflict("Managed PostgreSQL rollback switch takeover lease has closed")
	}
	lease, err := repository.prepareManagedPostgresRollbackSwitchTakeover(
		ctx,
		ref,
		revision,
		actor,
		started,
		authorization,
		guards,
		at,
	)
	if err != nil {
		return zero, err
	}
	defer keyvalue.ClearMutationValues(lease.Change.Mutations)
	if lease.ReplayRevision == 0 || lease.Scope != scope {
		return zero, conflict("Managed PostgreSQL rollback switch dispatch does not match the admitted lease")
	}
	if err := executionplan.ValidateManagedPostgresRollbackSwitchTakeover(view.Attempt.Attempt, started.delivery, authorization.grant.Effect, scope); err != nil {
		return zero, err
	}
	stored := storedManagedPostgresRollbackSwitchDispatch{Attempt: ref, GrantRevision: authorization.grantRevision,
		Effect: authorization.grant.Effect, RecordedAt: at, Takeover: &scope}
	write, err := prepareManagedPostgresRollbackMutation(lease.Change.Conditions,
		managedPostgresRollbackSwitchDispatchKey(ref.WorkID), managedPostgresRollbackDispatchKind, stored)
	if err != nil {
		return zero, err
	}
	return PreparedReceipt{Change: write}, nil
}

func (repository *Repository) prepareManagedPostgresRollbackSwitchTakeover(
	ctx context.Context,
	ref AttemptRef,
	revision int64,
	actor workexecution.Identity,
	started managedPostgresRollbackStartedDelivery,
	authorization managedPostgresRollbackSwitchAuthorization,
	guards []keyvalue.Condition,
	at time.Time,
) (PreparedManagedPostgresRollbackSwitchTakeover, error) {
	var zero PreparedManagedPostgresRollbackSwitchTakeover
	if authorization.dispatchRevision != 0 {
		return zero, conflict("Managed PostgreSQL rollback switch takeover requires an unused dispatch")
	}
	anchor, anchorAt := managedPostgresRollbackSwitchTakeoverAnchor(started, authorization)
	key := managedPostgresRollbackSwitchTakeoverKey(ref.WorkID, actor)
	lease := managedPostgresRollbackSwitchTakeoverLease(ref, actor, started, authorization)
	write, recovery, err := repository.prepareManagedPostgresRollbackTakeoverLease(
		ctx,
		revision,
		key,
		managedPostgresRollbackSwitchTakeoverKind,
		managedPostgresRollbackSwitchKey(
			ref.WorkID,
		),
		managedPostgresRollbackSwitchDispatchKey(ref.WorkID),
		lease,
		anchor,
		anchorAt,
		guards,
		at,
	)
	if err != nil {
		return zero, err
	}
	scope := executionplan.ManagedPostgresRollbackSwitchTakeoverScope{
		Recovery:       recovery,
		AnchorRevision: anchor,
		AnchorAt:       anchorAt,
	}
	return PreparedManagedPostgresRollbackSwitchTakeover{PreparedReceipt: write, Scope: scope}, nil
}

func managedPostgresRollbackSwitchTakeoverAnchor(started managedPostgresRollbackStartedDelivery,
	authorization managedPostgresRollbackSwitchAuthorization,
) (int64, time.Time) {
	if authorization.grantRevision > 0 {
		return authorization.grantRevision, authorization.grant.RecordedAt
	}
	return started.delivery.StartedRevision, started.recordedAt
}

func managedPostgresRollbackSwitchTakeoverLease(ref AttemptRef, actor workexecution.Identity,
	started managedPostgresRollbackStartedDelivery, authorization managedPostgresRollbackSwitchAuthorization,
) storedManagedPostgresRollbackTakeover {
	return storedManagedPostgresRollbackTakeover{
		Attempt:            ref,
		Actor:              actor,
		CheckpointRevision: started.delivery.StartedRevision,
		CheckpointProof:    started.delivery.StartedProof,
		GrantRevision:      authorization.grantRevision,
	}
}

func (repository *Repository) verifyManagedPostgresRollbackSwitchTakeoverDispatch(
	ctx context.Context,
	ref AttemptRef,
	revision int64,
	attempt workexecution.Attempt,
	started managedPostgresRollbackStartedDelivery,
	authorization managedPostgresRollbackSwitchAuthorization,
) (keyvalue.Condition, error) {
	var zero keyvalue.Condition
	dispatch := authorization.dispatch
	scope := *dispatch.Takeover
	recovery := scope.Recovery
	anchor, anchorAt := managedPostgresRollbackSwitchTakeoverAnchor(started, authorization)
	if scope.AnchorRevision != anchor || !scope.AnchorAt.Equal(anchorAt) ||
		recovery.Revision >= authorization.dispatchRevision ||
		!recordcodec.IsCanonicalUTC(dispatch.RecordedAt) ||
		dispatch.RecordedAt.Before(recovery.AdmittedAt) ||
		!dispatch.RecordedAt.Before(recovery.ExpiresAt) {
		return zero, conflict("Managed PostgreSQL rollback switch dispatch has no matching replacement lease")
	}
	if err := executionplan.ValidateManagedPostgresRollbackSwitchTakeover(attempt, started.delivery, authorization.grant.Effect, scope); err != nil {
		return zero, err
	}
	key := managedPostgresRollbackSwitchTakeoverKey(ref.WorkID, recovery.Actor)
	rows, err := repository.readExact(ctx, revision, key)
	if err != nil {
		return zero, err
	}
	defer keyvalue.ClearValues(rows)
	expected := managedPostgresRollbackSwitchTakeoverLease(ref, recovery.Actor, started, authorization)
	saved, err := openManagedPostgresRollbackTakeover(
		rows[0],
		key,
		managedPostgresRollbackSwitchTakeoverKind,
		revision,
		expected,
		anchor,
		anchorAt,
	)
	if err != nil || rows[0].ModRevision != recovery.Revision ||
		!saved.AdmittedAt.Equal(recovery.AdmittedAt) || !saved.ExpiresAt.Equal(recovery.ExpiresAt) {
		return zero, conflict("Managed PostgreSQL rollback switch dispatch differs from the durable takeover lease")
	}
	return keyvalue.Condition{Key: key, ModRevision: recovery.Revision}, nil
}
