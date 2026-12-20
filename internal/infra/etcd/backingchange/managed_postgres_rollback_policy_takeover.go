package backingchange

import (
	"context"
	"slices"
	"strconv"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/recordcodec"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

const managedPostgresRollbackPolicyTakeoverKind = "backing-change-managed-postgres-rollback-policy-takeover"

type storedManagedPostgresRollbackTakeover struct {
	Attempt            AttemptRef             `json:"attempt"`
	Actor              workexecution.Identity `json:"actor"`
	CheckpointRevision int64                  `json:"checkpoint_revision"`
	CheckpointProof    workexecution.Input    `json:"checkpoint_proof"`
	GrantRevision      int64                  `json:"grant_revision"`
	AdmittedAt         time.Time              `json:"admitted_at"`
	ExpiresAt          time.Time              `json:"expires_at"`
}

type PreparedManagedPostgresRollbackPolicyTakeover struct {
	PreparedReceipt
	Attempt        workexecution.Attempt
	Assignment     executionplan.ManagedPostgresRollbackAssignment
	Effect         change.RollbackEffect
	Artifact       []byte
	AnchorRevision int64
	AnchorAt       time.Time
	Recovery       executionplan.ManagedPostgresRollbackServingRecovery
}

func managedPostgresRollbackPolicyTakeoverKey(workID string, actor workexecution.Identity) string {
	return managedPostgresRollbackStateKey(
		workID,
	) + "/policy-takeover/" + actor.AgentID + "/" + strconv.FormatUint(
		actor.Generation,
		10,
	)
}

// PrepareManagedPostgresRollbackPolicyTakeover reserves read-only access to
// the switched primary. An absent policy dispatch is required at the same
// revision as the switch, executor, claims, artifact, and reservation checks.
func (repository *Repository) PrepareManagedPostgresRollbackPolicyTakeover(
	ctx context.Context,
	view workqueue.ResumeView,
	actor workexecution.Identity,
	at time.Time,
) (PreparedManagedPostgresRollbackPolicyTakeover, error) {
	var zero PreparedManagedPostgresRollbackPolicyTakeover
	if view.Checkpoint.Record == nil || view.Checkpoint.Record.Sequence != 4 {
		return zero, conflict("Managed PostgreSQL rollback policy takeover requires the committed reverse switch")
	}
	bound, err := repository.readManagedPostgresRollbackRecoveryAttempt(
		ctx,
		view,
		actor,
		managedPostgresRollbackServingRecoveryAccess,
	)
	if err != nil {
		return zero, err
	}
	defer clearManagedPostgresRollbackSource(&bound.source)
	ref, revision := postgresRollbackResultRef(view), view.Work.ReadRevision
	switched, authorization, err := repository.readManagedPostgresRollbackServingPhase(ctx, ref, revision, bound)
	if err != nil || authorization.dispatchRevision != 0 {
		return zero, err
	}
	artifact := bound.source.OriginalApplied.ComposeArtifact
	if len(artifact) == 0 || managedRollbackArtifactSHA(artifact) != switched.delivery.Original.PrimaryArtifactSHA256 {
		return zero, conflict("Managed PostgreSQL rollback policy takeover has no exact retained artifact")
	}
	guards, err := repository.managedPostgresRollbackRecoveryConditions(ctx, view, authorization.conditions)
	if err != nil {
		return zero, err
	}
	prepared, err := repository.prepareManagedPostgresRollbackPolicyTakeover(
		ctx,
		ref,
		revision,
		actor,
		switched,
		authorization,
		guards,
		at,
	)
	if err != nil {
		return zero, err
	}
	prepared.Attempt, prepared.Assignment = view.Attempt.Attempt, switched.delivery
	prepared.Effect, prepared.Artifact = authorization.grant.Effect, slices.Clone(artifact)
	return prepared, nil
}

// PrepareManagedPostgresRollbackPolicyTakeoverDispatch consumes the single
// policy effect key after verifying an observation from the current Agent.
func (repository *Repository) PrepareManagedPostgresRollbackPolicyTakeoverDispatch(
	ctx context.Context,
	view workqueue.ResumeView,
	scope executionplan.ManagedPostgresRollbackPolicyTakeoverScope,
	switchRevision int64,
	switchProof workexecution.Input,
	before executionplan.ManagedPostgresRollbackServingReadback,
	at time.Time,
) (PreparedReceipt, error) {
	var zero PreparedReceipt
	recovery := scope.Recovery
	if view.Checkpoint.Record == nil || view.Checkpoint.Record.Sequence != 4 ||
		!recordcodec.IsCanonicalUTC(at) || at.Before(before.ObservedAt) {
		return zero, conflict(
			"Managed PostgreSQL rollback policy dispatch requires the committed reverse switch and readback",
		)
	}
	bound, err := repository.readManagedPostgresRollbackRecoveryAttempt(
		ctx,
		view,
		recovery.Actor,
		managedPostgresRollbackServingRecoveryAccess,
	)
	if err != nil {
		return zero, err
	}
	defer clearManagedPostgresRollbackSource(&bound.source)
	ref, revision := postgresRollbackResultRef(view), view.Work.ReadRevision
	switched, authorization, err := repository.readManagedPostgresRollbackServingPhase(ctx, ref, revision, bound)
	if err != nil {
		return zero, err
	}
	if switched.delivery.SwitchRevision != switchRevision || switched.delivery.SwitchProof != switchProof {
		return zero, conflict("Managed PostgreSQL rollback policy dispatch differs from its reverse switch")
	}
	guards, err := repository.managedPostgresRollbackRecoveryConditions(ctx, view, authorization.conditions)
	if err != nil {
		return zero, err
	}
	if authorization.dispatchRevision != 0 {
		if authorization.dispatch.Takeover == nil || *authorization.dispatch.Takeover != scope ||
			authorization.dispatch.Before != before || at.Before(authorization.dispatch.RecordedAt) {
			return zero, conflict("Managed PostgreSQL rollback policy dispatch differs from its committed takeover")
		}
		return PreparedReceipt{
			Change:         workqueue.Change{Conditions: guards},
			ReplayRevision: authorization.dispatchRevision,
		}, nil
	}
	if at.Sub(before.ObservedAt) > postgresRollbackPreflightAge || !at.Before(recovery.ExpiresAt) {
		return zero, conflict(
			"Managed PostgreSQL rollback policy dispatch requires fresh readback under its takeover lease",
		)
	}
	lease, err := repository.prepareManagedPostgresRollbackPolicyTakeover(
		ctx,
		ref,
		revision,
		recovery.Actor,
		switched,
		authorization,
		guards,
		at,
	)
	if err != nil {
		return zero, err
	}
	defer keyvalue.ClearMutationValues(lease.Change.Mutations)
	if lease.ReplayRevision == 0 || lease.Recovery != recovery ||
		lease.AnchorRevision != scope.AnchorRevision || !lease.AnchorAt.Equal(scope.AnchorAt) {
		return zero, conflict(
			"Managed PostgreSQL rollback policy dispatch does not match the admitted observation lease",
		)
	}
	if err := executionplan.ValidateManagedPostgresRollbackPolicyTakeoverBefore(view.Attempt.Attempt, switched.delivery,
		authorization.grant.Effect, lease.AnchorRevision, lease.AnchorAt, recovery, before); err != nil {
		return zero, err
	}
	stored := storedManagedPostgresRollbackServingDispatch{
		Attempt: ref, GrantRevision: authorization.grantRevision, Before: before, RecordedAt: at, Takeover: &scope,
	}
	write, err := prepareManagedPostgresRollbackMutation(lease.Change.Conditions,
		managedPostgresRollbackServingDispatchKey(ref.WorkID), managedPostgresRollbackServingDispatchKind, stored)
	if err != nil {
		return zero, err
	}
	return PreparedReceipt{Change: write}, nil
}

func (repository *Repository) verifyManagedPostgresRollbackPolicyTakeoverDispatch(
	ctx context.Context,
	ref AttemptRef,
	revision, dispatchRevision int64,
	bound managedPostgresRollbackAssignment,
	switched managedPostgresRollbackSwitchedDelivery,
	authorization managedPostgresRollbackServingAuthorization,
	dispatch storedManagedPostgresRollbackServingDispatch,
) (keyvalue.Condition, error) {
	var zero keyvalue.Condition
	scope := *dispatch.Takeover
	recovery := scope.Recovery
	anchorRevision, anchorAt := switched.delivery.SwitchRevision, switched.recordedAt
	if authorization.grantRevision > 0 {
		anchorRevision, anchorAt = authorization.grantRevision, authorization.grant.RecordedAt
	}
	if scope.AnchorRevision != anchorRevision || !scope.AnchorAt.Equal(anchorAt) ||
		recovery.Revision >= dispatchRevision || !recordcodec.IsCanonicalUTC(dispatch.RecordedAt) ||
		dispatch.RecordedAt.Before(dispatch.Before.ObservedAt) || !dispatch.RecordedAt.Before(recovery.ExpiresAt) ||
		dispatch.RecordedAt.Sub(dispatch.Before.ObservedAt) > postgresRollbackPreflightAge {
		return zero, conflict(
			"Managed PostgreSQL rollback policy dispatch has no matching replacement observation window",
		)
	}
	if err := executionplan.ValidateManagedPostgresRollbackPolicyTakeoverBefore(bound.view.Attempt.Attempt, switched.delivery,
		authorization.grant.Effect, anchorRevision, anchorAt, recovery, dispatch.Before); err != nil {
		return zero, err
	}
	key := managedPostgresRollbackPolicyTakeoverKey(ref.WorkID, recovery.Actor)
	rows, err := repository.readExact(ctx, revision, key)
	if err != nil {
		return zero, err
	}
	defer keyvalue.ClearValues(rows)
	expected := storedManagedPostgresRollbackTakeover{Attempt: ref, Actor: recovery.Actor,
		CheckpointRevision: switched.delivery.SwitchRevision, CheckpointProof: switched.delivery.SwitchProof, GrantRevision: authorization.grantRevision}
	saved, err := openManagedPostgresRollbackTakeover(
		rows[0],
		key,
		managedPostgresRollbackPolicyTakeoverKind,
		revision,
		expected,
		anchorRevision,
		anchorAt,
	)
	if err != nil || rows[0].ModRevision != recovery.Revision ||
		!saved.AdmittedAt.Equal(recovery.AdmittedAt) || !saved.ExpiresAt.Equal(recovery.ExpiresAt) {
		return zero, conflict("Managed PostgreSQL rollback policy dispatch differs from its durable takeover lease")
	}
	return keyvalue.Condition{Key: key, ModRevision: recovery.Revision}, nil
}

func (repository *Repository) prepareManagedPostgresRollbackPolicyTakeover(
	ctx context.Context,
	ref AttemptRef,
	revision int64,
	actor workexecution.Identity,
	switched managedPostgresRollbackSwitchedDelivery,
	authorization managedPostgresRollbackServingAuthorization,
	guards []keyvalue.Condition,
	at time.Time,
) (PreparedManagedPostgresRollbackPolicyTakeover, error) {
	anchorRevision, anchorAt := switched.delivery.SwitchRevision, switched.recordedAt
	if authorization.grantRevision > 0 {
		anchorRevision, anchorAt = authorization.grantRevision, authorization.grant.RecordedAt
	}
	if authorization.dispatchRevision != 0 {
		return PreparedManagedPostgresRollbackPolicyTakeover{}, conflict(
			"Managed PostgreSQL rollback policy observation requires an undispatched policy",
		)
	}
	key := managedPostgresRollbackPolicyTakeoverKey(ref.WorkID, actor)
	lease := storedManagedPostgresRollbackTakeover{
		Attempt:            ref,
		Actor:              actor,
		CheckpointRevision: switched.delivery.SwitchRevision,
		CheckpointProof:    switched.delivery.SwitchProof,
		GrantRevision:      authorization.grantRevision,
	}
	write, recovery, err := repository.prepareManagedPostgresRollbackTakeoverLease(
		ctx,
		revision,
		key,
		managedPostgresRollbackPolicyTakeoverKind,
		managedPostgresRollbackServingGrantKey(ref.WorkID),
		managedPostgresRollbackServingDispatchKey(ref.WorkID),
		lease,
		anchorRevision,
		anchorAt,
		guards,
		at,
	)
	if err != nil {
		return PreparedManagedPostgresRollbackPolicyTakeover{}, err
	}
	return PreparedManagedPostgresRollbackPolicyTakeover{
		PreparedReceipt: write,
		AnchorRevision:  anchorRevision,
		AnchorAt:        anchorAt,
		Recovery:        recovery,
	}, nil
}

func (repository *Repository) prepareManagedPostgresRollbackTakeoverLease(
	ctx context.Context,
	revision int64,
	key, kind, grantKey, dispatchKey string,
	lease storedManagedPostgresRollbackTakeover,
	anchorRevision int64,
	anchorAt time.Time,
	guards []keyvalue.Condition,
	at time.Time,
) (PreparedReceipt, executionplan.ManagedPostgresRollbackServingRecovery, error) {
	var zero PreparedReceipt
	var noRecovery executionplan.ManagedPostgresRollbackServingRecovery
	ref, actor := lease.Attempt, lease.Actor
	if ref.validate() != nil || actor.Validate() != nil || actor.Executor != workexecution.Agent ||
		actor.HostID != ref.Executor.HostID || actor.Generation <= ref.Executor.Generation ||
		lease.CheckpointRevision <= 0 || lease.CheckpointProof.Validate() != nil ||
		!recordcodec.IsCanonicalUTC(at) || !recordcodec.IsCanonicalUTC(anchorAt) || at.Before(anchorAt) {
		return zero, noRecovery, conflict(
			"Managed PostgreSQL rollback takeover requires a valid checkpoint and replacement Agent",
		)
	}
	rows, err := repository.readExact(ctx, revision, key)
	if err != nil {
		return zero, noRecovery, err
	}
	defer keyvalue.ClearValues(rows)
	lease.AdmittedAt, lease.ExpiresAt = at, at.Add(managedPostgresRollbackServingRecoveryWindow)
	var prepared PreparedReceipt
	guards, err = keyvalue.MergeExactGuards(guards, []keyvalue.Condition{
		{Key: dispatchKey}, {Key: grantKey, ModRevision: lease.GrantRevision},
		{Key: key, ModRevision: rollbackOptionalRevision(rows[0])},
	})
	if err != nil {
		return zero, noRecovery, err
	}
	prepared.Change.Conditions = guards
	if row := rows[0]; row != nil {
		saved, err := openManagedPostgresRollbackTakeover(row, key, kind, revision, lease, anchorRevision, anchorAt)
		if err != nil || at.Before(saved.AdmittedAt) {
			return zero, noRecovery, conflict("Managed PostgreSQL rollback takeover cannot reopen its prior lease")
		}
		if at.Before(saved.ExpiresAt) {
			lease, prepared.ReplayRevision = saved, row.ModRevision
		}
	}
	if prepared.ReplayRevision == 0 {
		prepared.Change, err = prepareManagedPostgresRollbackMutation(guards, key, kind, lease)
		if err != nil {
			return zero, noRecovery, err
		}
	}
	return prepared, executionplan.ManagedPostgresRollbackServingRecovery{
		Actor:      actor,
		Revision:   prepared.ReplayRevision,
		AdmittedAt: lease.AdmittedAt,
		ExpiresAt:  lease.ExpiresAt,
	}, nil
}

func openManagedPostgresRollbackTakeover(row *keyvalue.KeyValue, key, kind string, revision int64,
	expected storedManagedPostgresRollbackTakeover, anchorRevision int64, anchorAt time.Time,
) (storedManagedPostgresRollbackTakeover, error) {
	var zero storedManagedPostgresRollbackTakeover
	saved, err := decode[storedManagedPostgresRollbackTakeover](kind, row, key, revision)
	expected.AdmittedAt, expected.ExpiresAt = saved.AdmittedAt, saved.ExpiresAt
	if err != nil || row.Version <= 0 || row.ModRevision <= anchorRevision || saved != expected ||
		!recordcodec.IsCanonicalUTC(saved.AdmittedAt) || !recordcodec.IsCanonicalUTC(saved.ExpiresAt) ||
		saved.AdmittedAt.Before(
			anchorAt,
		) || !saved.ExpiresAt.Equal(saved.AdmittedAt.Add(managedPostgresRollbackServingRecoveryWindow)) {
		return zero, conflict("Managed PostgreSQL rollback takeover has no exact bounded observation lease")
	}
	return saved, nil
}
