package backingservices

import (
	"context"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	native "github.com/AlanD20/groundplane/internal/infra/etcd/backingchange"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

func encodeInterruptedPostgresStandbyRemovalDelivery(scope native.InterruptedPostgresReplicationStandbyRemoval,
	actor workexecution.Identity, priorRevision int64,
) (*agentpb.BackingChangePostgresReplicationBridgeRetirementDelivery, error) {
	grant, grantEvidence := scope.RemovalGrant, scope.RemovalGrantEvidence
	if priorRevision != 0 && priorRevision == scope.RemovalRetryPrior.Revision {
		grant, grantEvidence = scope.RemovalRetryPrior, scope.RemovalRetryPriorEvidence
	}
	if priorRevision != 0 && grant.Revision != priorRevision {
		return nil, errs.New(errs.KindStateConflict, "PostgreSQL interrupted standby removal retry scope changed")
	}
	wire := interruptedPostgresStandbyRemovalScope(scope, actor)
	if grant.Revision != 0 {
		wire.ProtectedSourceRecovery.Standby.Removal.Observation = grant.Observation
	}
	if priorRevision != 0 {
		wire.ProtectedSourceRecovery.Standby.Removal.Retry = &executionplan.PostgresReplicationStandbyRemovalRetry{
			PriorGrant: grant, PriorEvidence: grantEvidence,
		}
	}
	return executionplan.EncodePostgresReplicationBridgeRetirementDelivery(wire)
}

func interruptedPostgresStandbyRemovalScope(scope native.InterruptedPostgresReplicationStandbyRemoval,
	actor workexecution.Identity,
) executionplan.PostgresReplicationBridgeRetirementScope {
	wire := interruptedPostgresStandbyRecoveryScope(scope.InterruptedPostgresReplicationStandby, actor)
	wire.ProtectedSourceRecovery.Standby.Removal = &executionplan.PostgresReplicationStandbyRemoval{
		Observation: scope.CustodyObservation, Revision: scope.CustodyRevision, Evidence: scope.CustodyEvidence,
	}
	return wire
}

func (owner *InstanceRestoreWork) continueInterruptedPostgresStandbyRemoval(
	ctx context.Context,
	actor workexecution.Identity,
	session []keyvalue.Condition,
	request *agentpb.BackingChangePostgresReplicationBridgeRetirementRequest,
) (*agentpb.BackingChangePostgresReplicationBridgeRetirementReply, error) {
	var claimed executionplan.PostgresReplicationBridgeRetirementScope
	var removed *backingchange.PostgresReplicationStandbyRemoved
	var retry backingchange.PostgresReplicationStandbyRemovalRetry
	var err error
	retrying := executionplan.IsPostgresReplicationStandbyRemovalRetryRequest(request)
	if retrying {
		claimed, retry, err = executionplan.DecodePostgresReplicationStandbyRemovalRetryRequest(request, actor)
	} else {
		claimed, removed, err = executionplan.DecodePostgresReplicationStandbyRemovalRequest(request, actor)
	}
	if err != nil {
		return nil, err
	}
	forward := claimed.Forward
	view, err := owner.queue.ReadResume(ctx, forward.TaskID, forward.WorkItemID, forward.ID, forward.Executor)
	if err != nil {
		return nil, err
	}
	ref, revision, now := backingChangeAttemptRef(forward), view.Work.ReadRevision, time.Now().UTC()
	scope, err := owner.changes.ReadInterruptedPostgresReplicationStandbyRemoval(ctx, ref, revision, actor, now)
	if err != nil {
		return nil, err
	}
	var priorRevision int64
	if prior := claimed.ProtectedSourceRecovery.Standby.Removal.Retry; prior != nil {
		priorRevision = prior.PriorGrant.Revision
	}
	delivery, err := encodeInterruptedPostgresStandbyRemovalDelivery(scope, actor, priorRevision)
	if err != nil {
		return nil, err
	}
	if !proto.Equal(delivery.GetScope(), request.GetScope()) {
		return nil, errs.New(errs.KindStateConflict, "PostgreSQL interrupted standby removal scope changed")
	}
	if removed != nil {
		prepared, err := owner.changes.PrepareInterruptedPostgresReplicationStandbyRemoved(
			ctx,
			ref,
			revision,
			actor,
			*removed,
			now,
		)
		if err != nil {
			return nil, err
		}
		committed, err := owner.changes.CommitInterruptedPostgresReplicationStandbyCheckpoint(
			ctx, ref, actor,
			prepared.Change,
			session,
			removed.GrantRevision,
			prepared.ReplayRevision,
		)
		if err != nil {
			return nil, err
		}
		return executionplan.EncodePostgresReplicationBridgeRetirementReply(
			request,
			executionplan.PostgresReplicationBridgeRetirementResult{
				StandbyRemoved: &prepared.Removed, Revision: committed, Evidence: prepared.Evidence,
			},
		)
	}
	predecessor := claimed.ProtectedSourceRecovery.Standby.Removal.Revision
	var prepared native.PreparedInterruptedPostgresReplicationStandbyRemoval
	if retrying {
		predecessor = priorRevision
		prepared, err = owner.changes.PrepareInterruptedPostgresReplicationStandbyRemovalRetry(
			ctx, ref, revision, actor, retry, now,
		)
	} else {
		prepared, err = owner.changes.PrepareInterruptedPostgresReplicationStandbyRemoval(
			ctx, ref, revision, actor, predecessor, now,
		)
	}
	if err != nil {
		return nil, err
	}
	committed, err := owner.changes.CommitInterruptedPostgresReplicationStandbyCheckpoint(
		ctx, ref, actor,
		prepared.Change,
		session,
		predecessor,
		prepared.ReplayRevision,
	)
	if err != nil {
		return nil, err
	}
	prepared.Grant.Revision = committed
	return executionplan.EncodePostgresReplicationBridgeRetirementReply(
		request,
		executionplan.PostgresReplicationBridgeRetirementResult{
			StandbyRemovalGrant: &prepared.Grant, Revision: committed, Evidence: prepared.GrantEvidence,
		},
	)
}
