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

func (owner *InstanceRestoreWork) prepareInterruptedPostgresProtectedSourceTLSRetirementDelivery(ctx context.Context,
	ref native.AttemptRef, revision int64, actor workexecution.Identity, session []keyvalue.Condition, now time.Time,
) (*agentpb.BackingChangePostgresReplicationBridgeRetirementDelivery, error) {
	scope, err := owner.changes.ReadInterruptedPostgresReplicationProtectedSourceTLSRetirement(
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
	if scope.TLSRetiredRevision != 0 {
		return owner.prepareInterruptedPostgresSlotRecoveryDelivery(ctx, ref, revision, actor, session, now)
	}
	if scope.TLSRetirement.Revision != 0 &&
		(!now.Before(scope.TLSRetirement.ExpiresAt) || scope.TLSRetryPriorRevision != 0) {
		return owner.prepareInterruptedPostgresProtectedSourceTLSRetirementRecoveryDelivery(
			ctx,
			ref,
			revision,
			actor,
			session,
			scope,
			now,
		)
	}
	if now.Before(scope.RoleRetirement.ExpiresAt) {
		return nil, nil
	}
	if _, err := owner.commitPostgresPreparationRecoveryCheckpoint(ctx, ref, actor, workqueue.Change{Conditions: scope.Conditions}, session, 0, 0); err != nil {
		return nil, err
	}
	return encodeInterruptedPostgresProtectedSourceTLSRetirementDelivery(scope, actor)
}

func encodeInterruptedPostgresProtectedSourceTLSRetirementDelivery(
	scope native.InterruptedPostgresReplicationProtectedSourceTLSRetirement,
	actor workexecution.Identity,
) (*agentpb.BackingChangePostgresReplicationBridgeRetirementDelivery, error) {
	return executionplan.EncodePostgresReplicationBridgeRetirementDelivery(
		interruptedPostgresProtectedSourceTLSRetirementScope(scope, actor),
	)
}

func interruptedPostgresProtectedSourceTLSRetirementScope(
	scope native.InterruptedPostgresReplicationProtectedSourceTLSRetirement,
	actor workexecution.Identity,
) executionplan.PostgresReplicationBridgeRetirementScope {
	wire := interruptedPostgresProtectedSourceRoleRetirementScope(
		scope.InterruptedPostgresReplicationProtectedSourceRoleRetirement,
		actor,
	)
	wire.ProtectedSourceRecovery.SQLRecovery.Reload.RoleRetirement.TLSRetirement = &executionplan.PostgresReplicationProtectedSourceTLSRetirement{
		RoleGrant:              scope.RoleRetirement,
		RoleRetirementEvidence: scope.RoleRetirementEvidence,
		RoleRetired:            scope.RoleRetired,
		RoleRetiredRevision:    scope.RoleRetiredRevision,
		RoleRetiredEvidence:    scope.RoleRetiredEvidence,
	}
	return wire
}

func (owner *InstanceRestoreWork) continueInterruptedPostgresProtectedSourceTLSRetirement(
	ctx context.Context,
	actor workexecution.Identity,
	session []keyvalue.Condition,
	request *agentpb.BackingChangePostgresReplicationBridgeRetirementRequest,
) (*agentpb.BackingChangePostgresReplicationBridgeRetirementReply, error) {
	claimed, retired, err := executionplan.DecodePostgresReplicationProtectedSourceTLSRetirementRequest(request, actor)
	if err != nil {
		return nil, err
	}
	forward := claimed.Forward
	view, err := owner.queue.ReadResume(ctx, forward.TaskID, forward.WorkItemID, forward.ID, forward.Executor)
	if err != nil {
		return nil, err
	}
	ref, revision, now := backingChangeAttemptRef(forward), view.Work.ReadRevision, time.Now().UTC()
	scope, err := owner.changes.ReadInterruptedPostgresReplicationProtectedSourceTLSRetirement(
		ctx,
		ref,
		revision,
		actor,
		now,
	)
	if err != nil {
		return nil, err
	}
	delivery, err := encodeInterruptedPostgresProtectedSourceTLSRetirementDelivery(scope, actor)
	if err != nil {
		return nil, err
	}
	if !proto.Equal(delivery.GetScope(), request.GetScope()) {
		return nil, errs.New(
			errs.KindStateConflict,
			"PostgreSQL interrupted protected-source TLS retirement scope changed",
		)
	}
	if retired != nil {
		prepared, err := owner.changes.PrepareInterruptedPostgresReplicationProtectedSourceTLSRetired(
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
				ProtectedSourceTLSRetired: &prepared.Retired, Revision: committed, Evidence: prepared.Evidence,
			},
		)
	}
	observation := claimed.ProtectedSourceRecovery.SQLRecovery.Reload.RoleRetirement.TLSRetirement.RoleRetiredRevision
	prepared, err := owner.changes.PrepareInterruptedPostgresReplicationProtectedSourceTLSRetirement(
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
			ProtectedSourceTLSRetirementGrant: &prepared.Grant, Revision: committed, Evidence: prepared.Evidence,
		},
	)
}
