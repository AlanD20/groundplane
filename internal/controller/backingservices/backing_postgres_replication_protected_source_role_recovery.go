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

func (owner *InstanceRestoreWork) prepareInterruptedPostgresProtectedSourceRoleRetirementRecoveryDelivery(
	ctx context.Context,
	ref native.AttemptRef,
	revision int64,
	actor workexecution.Identity,
	session []keyvalue.Condition,
	scope native.InterruptedPostgresReplicationProtectedSourceRoleRetirement,
	now time.Time,
) (*agentpb.BackingChangePostgresReplicationBridgeRetirementDelivery, error) {
	var recovery executionplan.PostgresReplicationProtectedSourceRoleRetirementRecovery
	if !now.Before(scope.RoleRetirement.ExpiresAt) {
		current, err := owner.changes.ReadInterruptedPostgresReplicationProtectedSourceRoleRetirementRecovery(
			ctx,
			ref,
			revision,
			actor,
			now,
		)
		if err != nil {
			return nil, err
		}
		scope = current.InterruptedPostgresReplicationProtectedSourceRoleRetirement
		recovery = interruptedPostgresProtectedSourceRoleRetirementRecovery(
			scope.RoleRetirement,
			scope.RoleRetirementEvidence,
			current.RecoveryObservation,
			current.RecoveryObservationRevision,
			current.RecoveryObservationEvidence,
		)
	} else {
		recovery = interruptedPostgresProtectedSourceRoleRetirementRecovery(scope.RoleRetryPrior, scope.RoleRetryPriorEvidence,
			scope.RoleRetryObservation, scope.RoleRetryObservationRevision, scope.RoleRetryObservationEvidence)
	}
	if _, err := owner.commitPostgresPreparationRecoveryCheckpoint(ctx, ref, actor, workqueue.Change{Conditions: scope.Conditions}, session, 0, 0); err != nil {
		return nil, err
	}
	return encodeInterruptedPostgresProtectedSourceRoleRetirementRecoveryDelivery(scope, actor, recovery)
}

func interruptedPostgresProtectedSourceRoleRetirementRecovery(
	prior backingchange.PostgresReplicationProtectedSourceRoleRetirementGrant,
	priorEvidence workexecution.Input,
	observed backingchange.PostgresReplicationProtectedSourceRoleRetirementRecoveryObservation,
	observationRevision int64,
	observationEvidence workexecution.Input,
) executionplan.PostgresReplicationProtectedSourceRoleRetirementRecovery {
	recovery := executionplan.PostgresReplicationProtectedSourceRoleRetirementRecovery{
		PriorGrant: prior, PriorEvidence: priorEvidence,
	}
	if observationRevision > 0 {
		recovery.Observation, recovery.ObservationRevision = &observed, observationRevision
		recovery.ObservationEvidence = observationEvidence
	}
	return recovery
}

func encodeInterruptedPostgresProtectedSourceRoleRetirementRecoveryDelivery(
	scope native.InterruptedPostgresReplicationProtectedSourceRoleRetirement,
	actor workexecution.Identity,
	recovery executionplan.PostgresReplicationProtectedSourceRoleRetirementRecovery,
) (*agentpb.BackingChangePostgresReplicationBridgeRetirementDelivery, error) {
	wire := interruptedPostgresProtectedSourceRoleRetirementScope(scope, actor)
	wire.ProtectedSourceRecovery.SQLRecovery.Reload.RoleRetirement.Recovery = &recovery
	return executionplan.EncodePostgresReplicationBridgeRetirementDelivery(wire)
}

func (owner *InstanceRestoreWork) continueInterruptedPostgresProtectedSourceRoleRetirementRecovery(ctx context.Context,
	actor workexecution.Identity, session []keyvalue.Condition,
	request *agentpb.BackingChangePostgresReplicationBridgeRetirementRequest,
) (*agentpb.BackingChangePostgresReplicationBridgeRetirementReply, error) {
	scope, observed, retired, err := executionplan.DecodePostgresReplicationProtectedSourceRoleRetirementRecoveryRequest(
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
	history, err := owner.changes.ReadInterruptedPostgresReplicationProtectedSourceRoleRetirement(
		ctx,
		ref,
		revision,
		actor,
		now,
	)
	if err != nil {
		return nil, err
	}
	claimed := scope.ProtectedSourceRecovery.SQLRecovery.Reload.RoleRetirement.Recovery
	exact, err := owner.readPostgresProtectedSourceRoleRetirementRecoveryRequestScope(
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
			"PostgreSQL interrupted protected-source role recovery scope changed",
		)
	}
	result := executionplan.PostgresReplicationBridgeRetirementResult{}
	switch {
	case observed != nil:
		prepared, err := owner.changes.PrepareInterruptedPostgresReplicationProtectedSourceRoleRetirementRecoveryObservation(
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
		result.ProtectedSourceRoleRetirementRecoveryObservation, result.Evidence = &prepared.Observation, prepared.Evidence
	case retired != nil:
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
		result.ProtectedSourceRoleRetired, result.Evidence = &prepared.Retired, prepared.Evidence
	default:
		prepared, err := owner.changes.PrepareInterruptedPostgresReplicationProtectedSourceRoleRetirementRetry(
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
		result.ProtectedSourceRoleRetirementGrant, result.Evidence = &prepared.Grant, prepared.Evidence
	}
	return executionplan.EncodePostgresReplicationBridgeRetirementReply(request, result)
}

func (owner *InstanceRestoreWork) readPostgresProtectedSourceRoleRetirementRecoveryRequestScope(ctx context.Context,
	ref native.AttemptRef, revision int64, actor workexecution.Identity,
	history native.InterruptedPostgresReplicationProtectedSourceRoleRetirement,
	claimed executionplan.PostgresReplicationProtectedSourceRoleRetirementRecovery, now time.Time,
) (*agentpb.BackingChangePostgresReplicationBridgeRetirementDelivery, error) {
	if claimed.PriorGrant.Revision == history.RoleRetirement.Revision {
		recovery := interruptedPostgresProtectedSourceRoleRetirementRecovery(
			history.RoleRetirement,
			history.RoleRetirementEvidence,
			backingchange.PostgresReplicationProtectedSourceRoleRetirementRecoveryObservation{},
			0,
			workexecution.Input{},
		)
		if claimed.Observation != nil {
			current, err := owner.changes.ReadInterruptedPostgresReplicationProtectedSourceRoleRetirementRecovery(
				ctx,
				ref,
				revision,
				actor,
				now,
			)
			if err != nil {
				return nil, err
			}
			recovery = interruptedPostgresProtectedSourceRoleRetirementRecovery(
				history.RoleRetirement,
				history.RoleRetirementEvidence,
				current.RecoveryObservation,
				current.RecoveryObservationRevision,
				current.RecoveryObservationEvidence,
			)
		}
		return encodeInterruptedPostgresProtectedSourceRoleRetirementRecoveryDelivery(history, actor, recovery)
	}
	if claimed.Observation != nil && claimed.PriorGrant.Revision == history.RoleRetryPriorRevision {
		recovery := interruptedPostgresProtectedSourceRoleRetirementRecovery(
			history.RoleRetryPrior,
			history.RoleRetryPriorEvidence,
			history.RoleRetryObservation,
			history.RoleRetryObservationRevision,
			history.RoleRetryObservationEvidence,
		)
		return encodeInterruptedPostgresProtectedSourceRoleRetirementRecoveryDelivery(history, actor, recovery)
	}
	return nil, errs.New(errs.KindStateConflict, "PostgreSQL interrupted role recovery predecessor changed")
}
