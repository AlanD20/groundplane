package backingservices

import (
	"context"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	native "github.com/AlanD20/groundplane/internal/infra/etcd/backingchange"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

func (owner *InstanceRestoreWork) prepareInterruptedPostgresStandbyAccessRetirementDelivery(ctx context.Context,
	ref native.AttemptRef, revision int64, actor workexecution.Identity, session []keyvalue.Condition, now time.Time,
) (*agentpb.BackingChangePostgresReplicationBridgeRetirementDelivery, error) {
	scope, err := owner.changes.ReadInterruptedPostgresReplicationStandbyAccessRetirement(
		ctx,
		ref,
		revision,
		actor,
		now,
	)
	if kind, _ := errs.KindOf(err); kind == errs.KindStateConflict {
		return nil, nil
	}
	if err != nil || scope.AccessRetiredRevision != 0 || now.Before(scope.RemovalGrant.ExpiresAt) {
		return nil, err
	}
	if _, err := owner.changes.CommitInterruptedPostgresReplicationStandbyCheckpoint(
		ctx, ref, actor, workqueue.Change{Conditions: scope.Conditions}, session, 0, 0,
	); err != nil {
		return nil, err
	}
	var priorRevision int64
	if scope.AccessRetirement.Revision != 0 && !now.Before(scope.AccessRetirement.ExpiresAt) {
		priorRevision = scope.AccessRetirement.Revision
	}
	return encodeInterruptedPostgresStandbyAccessRetirementDelivery(scope, actor, priorRevision)
}

func encodeInterruptedPostgresStandbyAccessRetirementDelivery(
	scope native.InterruptedPostgresReplicationStandbyAccessRetirement,
	actor workexecution.Identity,
	priorRevision int64,
) (*agentpb.BackingChangePostgresReplicationBridgeRetirementDelivery, error) {
	wire := interruptedPostgresStandbyRemovalScope(scope.InterruptedPostgresReplicationStandbyRemoval, actor)
	wire.ProtectedSourceRecovery.Standby.Removal.Observation = scope.RemovalGrant.Observation
	wire.ProtectedSourceRecovery.Standby.Removal.Access = &executionplan.PostgresReplicationStandbyAccessRetirement{
		RemovalGrant: scope.RemovalGrant, RemovalEvidence: scope.RemovalGrantEvidence,
		Removed: scope.Removed, RemovedRevision: scope.RemovedRevision, RemovedEvidence: scope.RemovedEvidence,
	}
	if priorRevision != 0 {
		grant, evidence := scope.AccessRetirement, scope.AccessRetirementEvidence
		if priorRevision == scope.AccessRetryPrior.Revision {
			grant, evidence = scope.AccessRetryPrior, scope.AccessRetryPriorEvidence
		}
		if grant.Revision != priorRevision {
			return nil, errs.New(errs.KindStateConflict, "PostgreSQL interrupted standby access retry scope changed")
		}
		wire.ProtectedSourceRecovery.Standby.Removal.Access.Retry = &executionplan.PostgresReplicationStandbyAccessRetry{
			PriorGrant:    grant,
			PriorEvidence: evidence,
		}
	}
	return executionplan.EncodePostgresReplicationBridgeRetirementDelivery(wire)
}

func (owner *InstanceRestoreWork) continueInterruptedPostgresStandbyAccessRetirement(
	ctx context.Context,
	actor workexecution.Identity,
	session []keyvalue.Condition,
	request *agentpb.BackingChangePostgresReplicationBridgeRetirementRequest,
) (*agentpb.BackingChangePostgresReplicationBridgeRetirementReply, error) {
	var claimed executionplan.PostgresReplicationBridgeRetirementScope
	var retired *backingchange.PostgresReplicationStandbyAccessRetired
	var retry backingchange.PostgresReplicationStandbyAccessRetirementRetryObservation
	var err error
	retrying := executionplan.IsPostgresReplicationStandbyAccessRetryRequest(request)
	if retrying {
		claimed, retry, err = executionplan.DecodePostgresReplicationStandbyAccessRetryRequest(request, actor)
	} else {
		claimed, retired, err = executionplan.DecodePostgresReplicationStandbyAccessRetirementRequest(request, actor)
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
	scope, err := owner.changes.ReadInterruptedPostgresReplicationStandbyAccessRetirement(
		ctx,
		ref,
		revision,
		actor,
		now,
	)
	if err != nil {
		return nil, err
	}
	access := claimed.ProtectedSourceRecovery.Standby.Removal.Access
	var priorRevision int64
	if prior := access.Retry; prior != nil {
		priorRevision = prior.PriorGrant.Revision
	}
	delivery, err := encodeInterruptedPostgresStandbyAccessRetirementDelivery(scope, actor, priorRevision)
	if err != nil {
		return nil, err
	}
	if !proto.Equal(delivery.GetScope(), request.GetScope()) {
		return nil, errs.New(errs.KindStateConflict, "PostgreSQL interrupted standby access retirement scope changed")
	}
	if retired != nil {
		prepared, err := owner.changes.PrepareInterruptedPostgresReplicationStandbyAccessRetired(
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
		committed, err := owner.changes.CommitInterruptedPostgresReplicationStandbyCheckpoint(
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
				StandbyAccessRetired: &prepared.Retired, Revision: committed, Evidence: prepared.Evidence,
			},
		)
	}
	predecessor := access.RemovedRevision
	var prepared native.PreparedInterruptedPostgresReplicationStandbyAccessRetirement
	if retrying {
		predecessor = priorRevision
		prepared, err = owner.changes.PrepareInterruptedPostgresReplicationStandbyAccessRetirementRetry(
			ctx, ref, revision, actor, priorRevision, retry, now,
		)
	} else {
		prepared, err = owner.changes.PrepareInterruptedPostgresReplicationStandbyAccessRetirement(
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
	if retrying {
		prepared.Grant.RetryRevision = committed
	}
	return executionplan.EncodePostgresReplicationBridgeRetirementReply(
		request,
		executionplan.PostgresReplicationBridgeRetirementResult{
			StandbyAccessRetirementGrant: &prepared.Grant, Revision: committed, Evidence: prepared.Evidence,
		},
	)
}
