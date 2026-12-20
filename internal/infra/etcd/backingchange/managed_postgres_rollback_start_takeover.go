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

const managedPostgresRollbackStartTakeoverKind = "backing-change-managed-postgres-rollback-start-takeover"

type PreparedManagedPostgresRollbackStartTakeover struct {
	PreparedReceipt
	Attempt    workexecution.Attempt
	Assignment executionplan.ManagedPostgresRollbackAssignment
	Artifact   []byte
	Scope      executionplan.ManagedPostgresRollbackStartTakeoverScope
}

func managedPostgresRollbackStartTakeoverKey(workID string, actor workexecution.Identity) string {
	return managedPostgresRollbackStateKey(
		workID,
	) + "/start-takeover/" + actor.AgentID + "/" + strconv.FormatUint(
		actor.Generation,
		10,
	)
}

func (repository *Repository) PrepareManagedPostgresRollbackStartTakeover(
	ctx context.Context,
	view workqueue.ResumeView,
	actor workexecution.Identity,
	at time.Time,
) (PreparedManagedPostgresRollbackStartTakeover, error) {
	var zero PreparedManagedPostgresRollbackStartTakeover
	if view.Checkpoint.Record == nil || view.Checkpoint.Record.Sequence != 2 {
		return zero, conflict("Managed PostgreSQL rollback Start takeover requires the committed original verification")
	}
	bound, err := repository.readManagedPostgresRollbackRecoveryAttempt(
		ctx,
		view,
		actor,
		managedPostgresRollbackStartedRecoveryAccess,
	)
	if err != nil {
		return zero, err
	}
	defer clearManagedPostgresRollbackSource(&bound.source)
	ref, revision := postgresRollbackResultRef(view), view.Work.ReadRevision
	verified, grant, err := repository.readManagedPostgresRollbackStartTakeoverPhase(ctx, ref, revision, bound)
	if err != nil || grant.revision != 0 {
		return zero, err
	}
	artifact := bound.source.OriginalApplied.ComposeArtifact
	if len(artifact) == 0 || managedRollbackArtifactSHA(artifact) != verified.delivery.Original.PrimaryArtifactSHA256 {
		return zero, conflict("Managed PostgreSQL rollback Start takeover has no exact retained artifact")
	}
	guards, err := repository.managedPostgresRollbackRecoveryConditions(ctx, view, grant.conditions)
	if err != nil {
		return zero, err
	}
	prepared, err := repository.prepareManagedPostgresRollbackStartTakeover(
		ctx,
		ref,
		revision,
		actor,
		verified,
		guards,
		at,
	)
	if err != nil {
		return zero, err
	}
	prepared.Attempt, prepared.Assignment, prepared.Artifact = view.Attempt.Attempt, verified.delivery, slices.Clone(
		artifact,
	)
	return prepared, nil
}

func (repository *Repository) PrepareManagedPostgresRollbackStartTakeoverDispatch(
	ctx context.Context,
	view workqueue.ResumeView,
	scope executionplan.ManagedPostgresRollbackStartTakeoverScope,
	verifiedRevision int64,
	verifiedProof workexecution.Input,
	at time.Time,
) (PreparedReceipt, error) {
	var zero PreparedReceipt
	if view.Checkpoint.Record == nil || view.Checkpoint.Record.Sequence != 2 || !recordcodec.IsCanonicalUTC(at) {
		return zero, conflict("Managed PostgreSQL rollback Start takeover dispatch requires the committed verification")
	}
	actor := scope.Recovery.Actor
	bound, err := repository.readManagedPostgresRollbackRecoveryAttempt(
		ctx,
		view,
		actor,
		managedPostgresRollbackStartedRecoveryAccess,
	)
	if err != nil {
		return zero, err
	}
	defer clearManagedPostgresRollbackSource(&bound.source)
	ref, revision := postgresRollbackResultRef(view), view.Work.ReadRevision
	verified, grant, err := repository.readManagedPostgresRollbackStartTakeoverPhase(ctx, ref, revision, bound)
	if err != nil {
		return zero, err
	}
	if verified.delivery.OriginalVerificationRevision != verifiedRevision ||
		verified.delivery.OriginalVerificationProof != verifiedProof {
		return zero, conflict("Managed PostgreSQL rollback Start takeover differs from its original verification")
	}
	guards, err := repository.managedPostgresRollbackRecoveryConditions(ctx, view, grant.conditions)
	if err != nil {
		return zero, err
	}
	if grant.revision != 0 {
		if grant.record.Takeover == nil || *grant.record.Takeover != scope || at.Before(grant.record.RecordedAt) {
			return zero, conflict("Managed PostgreSQL rollback Start grant differs from its committed takeover")
		}
		return PreparedReceipt{Change: workqueue.Change{Conditions: guards}, ReplayRevision: grant.revision}, nil
	}
	if at.Before(scope.Recovery.AdmittedAt) || !at.Before(scope.Recovery.ExpiresAt) {
		return zero, conflict("Managed PostgreSQL rollback Start takeover lease has closed")
	}
	lease, err := repository.prepareManagedPostgresRollbackStartTakeover(
		ctx,
		ref,
		revision,
		actor,
		verified,
		guards,
		at,
	)
	if err != nil {
		return zero, err
	}
	defer keyvalue.ClearMutationValues(lease.Change.Mutations)
	if lease.ReplayRevision == 0 || lease.Scope != scope {
		return zero, conflict("Managed PostgreSQL rollback Start dispatch does not match the admitted lease")
	}
	if err := executionplan.ValidateManagedPostgresRollbackStartTakeover(view.Attempt.Attempt, verified.delivery, grant.record.Effect, scope); err != nil {
		return zero, err
	}
	grant.record.RecordedAt, grant.record.Takeover = at, &scope
	write, err := prepareManagedPostgresRollbackMutation(lease.Change.Conditions,
		managedPostgresRollbackEnableKey(ref.WorkID), managedPostgresRollbackEnableKind, grant.record)
	if err != nil {
		return zero, err
	}
	return PreparedReceipt{Change: write}, nil
}

func (repository *Repository) readManagedPostgresRollbackStartTakeoverPhase(
	ctx context.Context,
	ref AttemptRef,
	revision int64,
	bound managedPostgresRollbackAssignment,
) (managedPostgresRollbackVerifiedDelivery, managedPostgresRollbackEnable, error) {
	verified, err := repository.readManagedPostgresRollbackVerifiedDelivery(ctx, ref, revision, bound)
	if err != nil {
		return managedPostgresRollbackVerifiedDelivery{}, managedPostgresRollbackEnable{}, err
	}
	grant, err := repository.readManagedPostgresRollbackEnable(ctx, ref, revision, bound, verified)
	if err != nil {
		return managedPostgresRollbackVerifiedDelivery{}, managedPostgresRollbackEnable{}, err
	}
	key := managedPostgresRollbackStartedKey(ref.WorkID)
	rows, err := repository.readExact(ctx, revision, key)
	if err != nil {
		return managedPostgresRollbackVerifiedDelivery{}, managedPostgresRollbackEnable{}, err
	}
	defer keyvalue.ClearValues(rows)
	if rows[0] != nil {
		return managedPostgresRollbackVerifiedDelivery{}, managedPostgresRollbackEnable{}, conflict(
			"Managed PostgreSQL rollback has original Start evidence without its checkpoint",
		)
	}
	grant.conditions = append(grant.conditions, keyvalue.Condition{Key: key})
	return verified, grant, nil
}

func (repository *Repository) prepareManagedPostgresRollbackStartTakeover(
	ctx context.Context,
	ref AttemptRef,
	revision int64,
	actor workexecution.Identity,
	verified managedPostgresRollbackVerifiedDelivery,
	guards []keyvalue.Condition,
	at time.Time,
) (PreparedManagedPostgresRollbackStartTakeover, error) {
	anchor, anchorAt := verified.delivery.OriginalVerificationRevision, verified.recordedAt
	key := managedPostgresRollbackStartTakeoverKey(ref.WorkID, actor)
	lease := managedPostgresRollbackStartTakeoverLease(ref, actor, verified)
	write, recovery, err := repository.prepareManagedPostgresRollbackTakeoverLease(
		ctx,
		revision,
		key,
		managedPostgresRollbackStartTakeoverKind,
		managedPostgresRollbackEnableKey(
			ref.WorkID,
		),
		managedPostgresRollbackStartedKey(ref.WorkID),
		lease,
		anchor,
		anchorAt,
		guards,
		at,
	)
	if err != nil {
		return PreparedManagedPostgresRollbackStartTakeover{}, err
	}
	scope := executionplan.ManagedPostgresRollbackStartTakeoverScope{
		Recovery:       recovery,
		AnchorRevision: anchor,
		AnchorAt:       anchorAt,
	}
	return PreparedManagedPostgresRollbackStartTakeover{PreparedReceipt: write, Scope: scope}, nil
}

func managedPostgresRollbackStartTakeoverLease(ref AttemptRef, actor workexecution.Identity,
	verified managedPostgresRollbackVerifiedDelivery,
) storedManagedPostgresRollbackTakeover {
	return storedManagedPostgresRollbackTakeover{
		Attempt:            ref,
		Actor:              actor,
		CheckpointRevision: verified.delivery.OriginalVerificationRevision,
		CheckpointProof:    verified.delivery.OriginalVerificationProof,
	}
}

func (repository *Repository) verifyManagedPostgresRollbackStartTakeoverDispatch(
	ctx context.Context,
	ref AttemptRef,
	revision, grantRevision int64,
	attempt workexecution.Attempt,
	verified managedPostgresRollbackVerifiedDelivery,
	grant storedManagedPostgresRollbackEnable,
) (keyvalue.Condition, error) {
	var zero keyvalue.Condition
	scope := *grant.Takeover
	recovery := scope.Recovery
	anchor, anchorAt := verified.delivery.OriginalVerificationRevision, verified.recordedAt
	if scope.AnchorRevision != anchor || !scope.AnchorAt.Equal(anchorAt) || recovery.Revision >= grantRevision ||
		!recordcodec.IsCanonicalUTC(
			grant.RecordedAt,
		) || grant.RecordedAt.Before(recovery.AdmittedAt) || !grant.RecordedAt.Before(recovery.ExpiresAt) {
		return zero, conflict("Managed PostgreSQL rollback Start grant has no matching replacement lease")
	}
	if err := executionplan.ValidateManagedPostgresRollbackStartTakeover(attempt, verified.delivery, grant.Effect, scope); err != nil {
		return zero, err
	}
	key := managedPostgresRollbackStartTakeoverKey(ref.WorkID, recovery.Actor)
	rows, err := repository.readExact(ctx, revision, key)
	if err != nil {
		return zero, err
	}
	defer keyvalue.ClearValues(rows)
	expected := managedPostgresRollbackStartTakeoverLease(ref, recovery.Actor, verified)
	saved, err := openManagedPostgresRollbackTakeover(
		rows[0],
		key,
		managedPostgresRollbackStartTakeoverKind,
		revision,
		expected,
		anchor,
		anchorAt,
	)
	if err != nil || rows[0].ModRevision != recovery.Revision ||
		!saved.AdmittedAt.Equal(recovery.AdmittedAt) || !saved.ExpiresAt.Equal(recovery.ExpiresAt) {
		return zero, conflict("Managed PostgreSQL rollback Start grant differs from the durable takeover lease")
	}
	return keyvalue.Condition{Key: key, ModRevision: recovery.Revision}, nil
}
