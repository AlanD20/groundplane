package backingservices

import (
	"context"
	"time"

	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	native "github.com/AlanD20/groundplane/internal/infra/etcd/backingchange"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

func (owner *InstanceRestoreWork) prepareInterruptedPostgresProtectedSourceRoleRetirementDelivery(ctx context.Context,
	ref native.AttemptRef, revision int64, actor workexecution.Identity, session []keyvalue.Condition, now time.Time,
) (*agentpb.BackingChangePostgresReplicationBridgeRetirementDelivery, error) {
	scope, err := owner.changes.ReadInterruptedPostgresReplicationProtectedSourceRoleRetirement(
		ctx,
		ref,
		revision,
		actor,
		now,
	)
	if kind, _ := errs.KindOf(err); kind == errs.KindStateConflict {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	if scope.RoleRetiredRevision != 0 {
		return owner.prepareInterruptedPostgresProtectedSourceTLSRetirementDelivery(
			ctx,
			ref,
			revision,
			actor,
			session,
			now,
		)
	}
	if scope.RoleRetirement.Revision != 0 &&
		(!now.Before(scope.RoleRetirement.ExpiresAt) || scope.RoleRetryPriorRevision != 0) {
		return owner.prepareInterruptedPostgresProtectedSourceRoleRetirementRecoveryDelivery(
			ctx,
			ref,
			revision,
			actor,
			session,
			scope,
			now,
		)
	}
	role := scope.Reloaded.Observation
	if role.RoleOID != 0 && (!role.RoleMarked || !role.RoleRestricted || role.RoleMemberships || role.RoleDepends ||
		role.RoleSettings || role.RoleSessions) {
		return nil, nil
	}
	if _, err := owner.commitPostgresPreparationRecoveryCheckpoint(ctx, ref, actor, workqueue.Change{Conditions: scope.Conditions}, session, 0, 0); err != nil {
		return nil, err
	}
	return encodeInterruptedPostgresProtectedSourceRoleRetirementDelivery(scope, actor)
}

func encodeInterruptedPostgresProtectedSourceRoleRetirementDelivery(
	scope native.InterruptedPostgresReplicationProtectedSourceRoleRetirement,
	actor workexecution.Identity,
) (*agentpb.BackingChangePostgresReplicationBridgeRetirementDelivery, error) {
	return executionplan.EncodePostgresReplicationBridgeRetirementDelivery(
		interruptedPostgresProtectedSourceRoleRetirementScope(scope, actor),
	)
}

func interruptedPostgresProtectedSourceRoleRetirementScope(
	scope native.InterruptedPostgresReplicationProtectedSourceRoleRetirement,
	actor workexecution.Identity,
) executionplan.PostgresReplicationBridgeRetirementScope {
	wire := interruptedPostgresProtectedSourceReloadScope(
		scope.InterruptedPostgresReplicationProtectedSourceReload,
		actor,
	)
	wire.ProtectedSourceRecovery.SQLRecovery.Reload.RoleRetirement = &executionplan.PostgresReplicationProtectedSourceRoleRetirement{
		ReloadGrant:      scope.Reload,
		ReloadEvidence:   scope.ReloadEvidence,
		Reloaded:         scope.Reloaded,
		ReloadedRevision: scope.ReloadedRevision,
		ReloadedEvidence: scope.ReloadedEvidence,
	}
	return wire
}

func (owner *InstanceRestoreWork) continueInterruptedPostgresProtectedSourceRoleRetirement(
	ctx context.Context,
	actor workexecution.Identity,
	session []keyvalue.Condition,
	request *agentpb.BackingChangePostgresReplicationBridgeRetirementRequest,
) (*agentpb.BackingChangePostgresReplicationBridgeRetirementReply, error) {
	claimed, retired, err := executionplan.DecodePostgresReplicationProtectedSourceRoleRetirementRequest(request, actor)
	if err != nil {
		return nil, err
	}
	forward := claimed.Forward
	view, err := owner.queue.ReadResume(ctx, forward.TaskID, forward.WorkItemID, forward.ID, forward.Executor)
	if err != nil {
		return nil, err
	}
	ref, revision, now := backingChangeAttemptRef(forward), view.Work.ReadRevision, time.Now().UTC()
	scope, err := owner.changes.ReadInterruptedPostgresReplicationProtectedSourceRoleRetirement(
		ctx,
		ref,
		revision,
		actor,
		now,
	)
	if err != nil {
		return nil, err
	}
	delivery, err := encodeInterruptedPostgresProtectedSourceRoleRetirementDelivery(scope, actor)
	if err != nil {
		return nil, err
	}
	if !proto.Equal(delivery.GetScope(), request.GetScope()) {
		return nil, errs.New(
			errs.KindStateConflict,
			"PostgreSQL interrupted protected-source role retirement scope changed",
		)
	}
	if retired != nil {
		prepared, err := owner.changes.PrepareInterruptedPostgresReplicationProtectedSourceRoleRetired(
			ctx,
			ref,
			revision,
			actor,
			*retired,
			now,
		)
		if err != nil {
			return nil, err
		}
		committed, err := owner.commitPostgresPreparationRecoveryCheckpoint(
			ctx, ref, actor,
			prepared.Change,
			session,
			retired.GrantRevision,
			prepared.ReplayRevision,
		)
		if err != nil {
			return nil, err
		}
		return executionplan.EncodePostgresReplicationBridgeRetirementReply(
			request,
			executionplan.PostgresReplicationBridgeRetirementResult{
				ProtectedSourceRoleRetired: &prepared.Retired, Revision: committed, Evidence: prepared.Evidence,
			},
		)
	}
	observation := claimed.ProtectedSourceRecovery.SQLRecovery.Reload.RoleRetirement.ReloadedRevision
	prepared, err := owner.changes.PrepareInterruptedPostgresReplicationProtectedSourceRoleRetirement(
		ctx,
		ref,
		revision,
		actor,
		observation,
		now,
	)
	if err != nil {
		return nil, err
	}
	committed, err := owner.commitPostgresPreparationRecoveryCheckpoint(
		ctx, ref, actor,
		prepared.Change,
		session,
		observation,
		prepared.ReplayRevision,
	)
	if err != nil {
		return nil, err
	}
	prepared.Grant.Revision = committed
	return executionplan.EncodePostgresReplicationBridgeRetirementReply(
		request,
		executionplan.PostgresReplicationBridgeRetirementResult{
			ProtectedSourceRoleRetirementGrant: &prepared.Grant, Revision: committed, Evidence: prepared.Evidence,
		},
	)
}
