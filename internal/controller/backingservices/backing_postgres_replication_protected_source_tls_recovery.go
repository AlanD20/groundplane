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

func (owner *InstanceRestoreWork) prepareInterruptedPostgresProtectedSourceTLSRetirementRecoveryDelivery(
	ctx context.Context,
	ref native.AttemptRef,
	revision int64,
	actor workexecution.Identity,
	session []keyvalue.Condition,
	scope native.InterruptedPostgresReplicationProtectedSourceTLSRetirement,
	now time.Time,
) (*agentpb.BackingChangePostgresReplicationBridgeRetirementDelivery, error) {
	var recovery executionplan.PostgresReplicationProtectedSourceTLSRetirementRecovery
	if !now.Before(scope.TLSRetirement.ExpiresAt) {
		current, err := owner.changes.ReadInterruptedPostgresReplicationProtectedSourceTLSRetirementRecovery(
			ctx,
			ref,
			revision,
			actor,
			now,
		)
		if err != nil {
			return nil, err
		}
		scope = current.InterruptedPostgresReplicationProtectedSourceTLSRetirement
		recovery = interruptedPostgresProtectedSourceTLSRetirementRecovery(
			scope.TLSRetirement,
			scope.TLSRetirementEvidence,
			current.RecoveryObservation,
			current.RecoveryObservationRevision,
			current.RecoveryObservationEvidence,
		)
	} else {
		recovery = interruptedPostgresProtectedSourceTLSRetirementRecovery(scope.TLSRetryPrior, scope.TLSRetryPriorEvidence,
			scope.TLSRetryObservation, scope.TLSRetryObservationRevision, scope.TLSRetryObservationEvidence)
	}
	if _, err := owner.commitPostgresPreparationRecoveryCheckpoint(ctx, ref, actor, workqueue.Change{Conditions: scope.Conditions}, session, 0, 0); err != nil {
		return nil, err
	}
	return encodeInterruptedPostgresProtectedSourceTLSRetirementRecoveryDelivery(scope, actor, recovery)
}

func interruptedPostgresProtectedSourceTLSRetirementRecovery(
	prior backingchange.PostgresReplicationProtectedSourceTLSRetirementGrant,
	priorEvidence workexecution.Input,
	observed backingchange.PostgresReplicationProtectedSourceTLSRetirementRetryObservation,
	observationRevision int64,
	observationEvidence workexecution.Input,
) executionplan.PostgresReplicationProtectedSourceTLSRetirementRecovery {
	recovery := executionplan.PostgresReplicationProtectedSourceTLSRetirementRecovery{
		PriorGrant: prior, PriorEvidence: priorEvidence,
	}
	if observationRevision > 0 {
		recovery.Observation, recovery.ObservationRevision = &observed, observationRevision
		recovery.ObservationEvidence = observationEvidence
	}
	return recovery
}

func encodeInterruptedPostgresProtectedSourceTLSRetirementRecoveryDelivery(
	scope native.InterruptedPostgresReplicationProtectedSourceTLSRetirement,
	actor workexecution.Identity,
	recovery executionplan.PostgresReplicationProtectedSourceTLSRetirementRecovery,
) (*agentpb.BackingChangePostgresReplicationBridgeRetirementDelivery, error) {
	wire := interruptedPostgresProtectedSourceTLSRetirementScope(scope, actor)
	wire.ProtectedSourceRecovery.SQLRecovery.Reload.RoleRetirement.TLSRetirement.Recovery = &recovery
	return executionplan.EncodePostgresReplicationBridgeRetirementDelivery(wire)
}

func (owner *InstanceRestoreWork) continueInterruptedPostgresProtectedSourceTLSRetirementRecovery(ctx context.Context,
	actor workexecution.Identity, session []keyvalue.Condition,
	request *agentpb.BackingChangePostgresReplicationBridgeRetirementRequest,
) (*agentpb.BackingChangePostgresReplicationBridgeRetirementReply, error) {
	scope, observed, retired, err := executionplan.DecodePostgresReplicationProtectedSourceTLSRetirementRecoveryRequest(
		request,
		actor,
	)
	if err != nil {
		return nil, err
	}
	forward := scope.Forward
	view, err := owner.queue.ReadResume(ctx, forward.TaskID, forward.WorkItemID, forward.ID, forward.Executor)
	if err != nil {
		return nil, err
	}
	ref, revision, now := backingChangeAttemptRef(forward), view.Work.ReadRevision, time.Now().UTC()
	history, err := owner.changes.ReadInterruptedPostgresReplicationProtectedSourceTLSRetirement(
		ctx,
		ref,
		revision,
		actor,
		now,
	)
	if err != nil {
		return nil, err
	}
	claimed := scope.ProtectedSourceRecovery.SQLRecovery.Reload.RoleRetirement.TLSRetirement.Recovery
	exact, err := owner.readPostgresProtectedSourceTLSRetirementRecoveryRequestScope(
		ctx,
		ref,
		revision,
		actor,
		history,
		*claimed,
		now,
	)
	if err != nil {
		return nil, err
	}
	if !proto.Equal(exact.GetScope(), request.GetScope()) {
		return nil, errs.New(
			errs.KindStateConflict,
			"PostgreSQL interrupted protected-source TLS recovery scope changed",
		)
	}
	result := executionplan.PostgresReplicationBridgeRetirementResult{}
	switch {
	case observed != nil:
		prepared, err := owner.changes.PrepareInterruptedPostgresReplicationProtectedSourceTLSRetirementRecoveryObservation(
			ctx,
			ref,
			revision,
			actor,
			*observed,
			now,
		)
		if err != nil {
			return nil, err
		}
		result.Revision, err = owner.commitPostgresPreparationRecoveryCheckpoint(
			ctx, ref, actor,
			prepared.Change,
			session,
			claimed.PriorGrant.Revision,
			prepared.ReplayRevision,
		)
		if err != nil {
			return nil, err
		}
		result.ProtectedSourceTLSRetirementRetryObservation, result.Evidence = &prepared.Observation, prepared.Evidence
	case retired != nil:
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
		result.Revision, err = owner.commitPostgresPreparationRecoveryCheckpoint(
			ctx, ref, actor,
			prepared.Change,
			session,
			retired.GrantRevision,
			prepared.ReplayRevision,
		)
		if err != nil {
			return nil, err
		}
		result.ProtectedSourceTLSRetired, result.Evidence = &prepared.Retired, prepared.Evidence
	default:
		prepared, err := owner.changes.PrepareInterruptedPostgresReplicationProtectedSourceTLSRetirementRetry(
			ctx, ref, revision, actor, claimed.PriorGrant.Revision, claimed.ObservationRevision, now,
		)
		if err != nil {
			return nil, err
		}
		result.Revision, err = owner.commitPostgresPreparationRecoveryCheckpoint(
			ctx, ref, actor,
			prepared.Change,
			session,
			claimed.ObservationRevision,
			prepared.ReplayRevision,
		)
		if err != nil {
			return nil, err
		}
		prepared.Grant.Revision = result.Revision
		result.ProtectedSourceTLSRetirementGrant, result.Evidence = &prepared.Grant, prepared.Evidence
	}
	return executionplan.EncodePostgresReplicationBridgeRetirementReply(request, result)
}

func (owner *InstanceRestoreWork) readPostgresProtectedSourceTLSRetirementRecoveryRequestScope(ctx context.Context,
	ref native.AttemptRef, revision int64, actor workexecution.Identity,
	history native.InterruptedPostgresReplicationProtectedSourceTLSRetirement,
	claimed executionplan.PostgresReplicationProtectedSourceTLSRetirementRecovery, now time.Time,
) (*agentpb.BackingChangePostgresReplicationBridgeRetirementDelivery, error) {
	if claimed.PriorGrant.Revision == history.TLSRetirement.Revision {
		recovery := interruptedPostgresProtectedSourceTLSRetirementRecovery(
			history.TLSRetirement,
			history.TLSRetirementEvidence,
			backingchange.PostgresReplicationProtectedSourceTLSRetirementRetryObservation{},
			0,
			workexecution.Input{},
		)
		if claimed.Observation != nil {
			current, err := owner.changes.ReadInterruptedPostgresReplicationProtectedSourceTLSRetirementRecovery(
				ctx,
				ref,
				revision,
				actor,
				now,
			)
			if err != nil {
				return nil, err
			}
			recovery = interruptedPostgresProtectedSourceTLSRetirementRecovery(
				history.TLSRetirement,
				history.TLSRetirementEvidence,
				current.RecoveryObservation,
				current.RecoveryObservationRevision,
				current.RecoveryObservationEvidence,
			)
		}
		return encodeInterruptedPostgresProtectedSourceTLSRetirementRecoveryDelivery(history, actor, recovery)
	}
	if claimed.Observation != nil && claimed.PriorGrant.Revision == history.TLSRetryPriorRevision {
		recovery := interruptedPostgresProtectedSourceTLSRetirementRecovery(
			history.TLSRetryPrior,
			history.TLSRetryPriorEvidence,
			history.TLSRetryObservation,
			history.TLSRetryObservationRevision,
			history.TLSRetryObservationEvidence,
		)
		return encodeInterruptedPostgresProtectedSourceTLSRetirementRecoveryDelivery(history, actor, recovery)
	}
	return nil, errs.New(errs.KindStateConflict, "PostgreSQL interrupted TLS recovery predecessor changed")
}
