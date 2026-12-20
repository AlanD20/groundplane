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

func encodeInterruptedPostgresStandbyStopDelivery(scope native.InterruptedPostgresReplicationStandbyStop,
	actor workexecution.Identity, priorRevision int64,
) (*agentpb.BackingChangePostgresReplicationBridgeRetirementDelivery, error) {
	grant, grantEvidence := scope.StopGrant, scope.StopGrantEvidence
	if priorRevision != 0 && priorRevision == scope.StopRetryPrior.Revision {
		grant, grantEvidence = scope.StopRetryPrior, scope.StopRetryPriorEvidence
	}
	if priorRevision != 0 && grant.Revision != priorRevision {
		return nil, errs.New(errs.KindStateConflict, "PostgreSQL interrupted standby stop retry scope changed")
	}
	wire := interruptedPostgresStandbyRecoveryScope(scope.InterruptedPostgresReplicationStandby, actor)
	observed, revision, evidence := scope.RecoveryObservation, scope.RecoveryObservationRevision, scope.RecoveryObservationEvidence
	if grant.Revision != 0 {
		observed, revision, evidence = grant.Observation, grant.ObservationRevision, scope.StopObservationEvidence
	}
	wire.ProtectedSourceRecovery.Standby.Stop = &executionplan.PostgresReplicationStandbyStop{
		Observation: observed, Revision: revision, Evidence: evidence,
	}
	if priorRevision != 0 {
		wire.ProtectedSourceRecovery.Standby.Stop.Retry = &executionplan.PostgresReplicationStandbyStopRetry{
			PriorGrant: grant, PriorEvidence: grantEvidence,
		}
	}
	return executionplan.EncodePostgresReplicationBridgeRetirementDelivery(wire)
}

func (owner *InstanceRestoreWork) continueInterruptedPostgresStandbyStop(
	ctx context.Context,
	actor workexecution.Identity,
	session []keyvalue.Condition,
	request *agentpb.BackingChangePostgresReplicationBridgeRetirementRequest,
) (*agentpb.BackingChangePostgresReplicationBridgeRetirementReply, error) {
	var claimed executionplan.PostgresReplicationBridgeRetirementScope
	var stopped *backingchange.PostgresReplicationStandbyStopped
	var retry backingchange.PostgresReplicationStandbyRecoveryObservation
	var err error
	retrying := executionplan.IsPostgresReplicationStandbyStopRetryRequest(request)
	if retrying {
		claimed, retry, err = executionplan.DecodePostgresReplicationStandbyStopRetryRequest(request, actor)
	} else {
		claimed, stopped, err = executionplan.DecodePostgresReplicationStandbyStopRequest(request, actor)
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
	scope, err := owner.changes.ReadInterruptedPostgresReplicationStandbyStop(ctx, ref, revision, actor, now)
	if err != nil {
		return nil, err
	}
	var priorRevision int64
	if prior := claimed.ProtectedSourceRecovery.Standby.Stop.Retry; prior != nil {
		priorRevision = prior.PriorGrant.Revision
	}
	delivery, err := encodeInterruptedPostgresStandbyStopDelivery(scope, actor, priorRevision)
	if err != nil {
		return nil, err
	}
	if !proto.Equal(delivery.GetScope(), request.GetScope()) {
		return nil, errs.New(errs.KindStateConflict, "PostgreSQL interrupted standby stop scope changed")
	}
	if stopped != nil {
		prepared, err := owner.changes.PrepareInterruptedPostgresReplicationStandbyStopped(
			ctx,
			ref,
			revision,
			actor,
			*stopped,
			now,
		)
		if err != nil {
			return nil, err
		}
		committed, err := owner.changes.CommitInterruptedPostgresReplicationStandbyCheckpoint(
			ctx, ref, actor,
			prepared.Change,
			session,
			stopped.GrantRevision,
			prepared.ReplayRevision,
		)
		if err != nil {
			return nil, err
		}
		return executionplan.EncodePostgresReplicationBridgeRetirementReply(
			request,
			executionplan.PostgresReplicationBridgeRetirementResult{
				StandbyStopped: &prepared.Stopped, Revision: committed, Evidence: prepared.Evidence,
			},
		)
	}
	predecessor := claimed.ProtectedSourceRecovery.Standby.Stop.Revision
	var prepared native.PreparedInterruptedPostgresReplicationStandbyStop
	if retrying {
		predecessor = priorRevision
		prepared, err = owner.changes.PrepareInterruptedPostgresReplicationStandbyStopRetry(
			ctx, ref, revision, actor, priorRevision, retry, now,
		)
	} else {
		prepared, err = owner.changes.PrepareInterruptedPostgresReplicationStandbyStop(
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
			StandbyStopGrant: &prepared.Grant, Revision: committed, Evidence: prepared.GrantEvidence,
		},
	)
}
