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

func (owner *InstanceRestoreWork) prepareInterruptedPostgresProtectedSourceReloadRecoveryDelivery(ctx context.Context,
	ref native.AttemptRef, revision int64, actor workexecution.Identity, session []keyvalue.Condition,
	scope native.InterruptedPostgresReplicationProtectedSourceReload, now time.Time,
) (*agentpb.BackingChangePostgresReplicationBridgeRetirementDelivery, error) {
	var recovery executionplan.PostgresReplicationProtectedSourceReloadRecovery
	if !now.Before(scope.Reload.ExpiresAt) {
		current, err := owner.changes.ReadInterruptedPostgresReplicationProtectedSourceReloadRecovery(
			ctx,
			ref,
			revision,
			actor,
			now,
		)
		if err != nil {
			return nil, err
		}
		scope = current.InterruptedPostgresReplicationProtectedSourceReload
		recovery = interruptedPostgresProtectedSourceReloadRecovery(scope.Reload, scope.ReloadEvidence,
			current.RecoveryObservation, current.RecoveryObservationRevision, current.RecoveryObservationEvidence)
	} else {
		recovery = interruptedPostgresProtectedSourceReloadRecovery(scope.ReloadRetryPrior, scope.ReloadRetryPriorEvidence,
			scope.ReloadRetryObservation, scope.Reload.ObservationRevision, scope.Reload.ObservationEvidence)
	}
	if _, err := owner.commitPostgresPreparationRecoveryCheckpoint(ctx, ref, actor, workqueue.Change{Conditions: scope.Conditions}, session, 0, 0); err != nil {
		return nil, err
	}
	return encodeInterruptedPostgresProtectedSourceReloadRecoveryDelivery(scope, actor, recovery)
}

func interruptedPostgresProtectedSourceReloadRecovery(
	prior backingchange.PostgresReplicationProtectedSourceReloadGrant,
	priorEvidence workexecution.Input,
	observed backingchange.PostgresReplicationProtectedSourceReloadRecoveryObservation,
	observationRevision int64,
	observationEvidence workexecution.Input,
) executionplan.PostgresReplicationProtectedSourceReloadRecovery {
	recovery := executionplan.PostgresReplicationProtectedSourceReloadRecovery{
		PriorGrant: prior, PriorEvidence: priorEvidence,
	}
	if observationRevision > 0 {
		recovery.Observation, recovery.ObservationRevision = &observed, observationRevision
		recovery.ObservationEvidence = observationEvidence
	}
	return recovery
}

func encodeInterruptedPostgresProtectedSourceReloadRecoveryDelivery(
	scope native.InterruptedPostgresReplicationProtectedSourceReload,
	actor workexecution.Identity,
	recovery executionplan.PostgresReplicationProtectedSourceReloadRecovery,
) (*agentpb.BackingChangePostgresReplicationBridgeRetirementDelivery, error) {
	wire := interruptedPostgresProtectedSourceSQLRecoveryScope(
		scope.InterruptedPostgresReplicationProtectedSourceSQL,
		actor,
	)
	prior := recovery.PriorGrant
	wire.ProtectedSourceRecovery.SQLRecovery.Reload = &executionplan.PostgresReplicationProtectedSourceReload{
		Observation: prior.Observation, Revision: prior.ObservationRevision, Evidence: prior.ObservationEvidence,
		Recovery: &recovery,
	}
	return executionplan.EncodePostgresReplicationBridgeRetirementDelivery(wire)
}

func (owner *InstanceRestoreWork) continueInterruptedPostgresProtectedSourceReloadRecovery(ctx context.Context,
	actor workexecution.Identity, session []keyvalue.Condition,
	request *agentpb.BackingChangePostgresReplicationBridgeRetirementRequest,
) (*agentpb.BackingChangePostgresReplicationBridgeRetirementReply, error) {
	scope, observed, reloaded, err := executionplan.DecodePostgresReplicationProtectedSourceReloadRecoveryRequest(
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
	history, err := owner.changes.ReadInterruptedPostgresReplicationProtectedSourceReload(
		ctx,
		ref,
		revision,
		actor,
		now,
	)
	if err != nil {
		return nil, err
	}
	claimed := scope.ProtectedSourceRecovery.SQLRecovery.Reload.Recovery
	exact, err := owner.readPostgresProtectedSourceReloadRecoveryRequestScope(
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
			"PostgreSQL interrupted protected-source reload recovery scope changed",
		)
	}
	result := executionplan.PostgresReplicationBridgeRetirementResult{}
	switch {
	case observed != nil:
		prepared, err := owner.changes.PrepareInterruptedPostgresReplicationProtectedSourceReloadRecoveryObservation(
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
		result.ProtectedSourceReloadRecoveryObservation, result.Evidence = &prepared.Observation, prepared.Evidence
	case reloaded != nil:
		prepared, err := owner.changes.PrepareInterruptedPostgresReplicationProtectedSourceReloaded(
			ctx,
			ref,
			revision,
			actor,
			*reloaded,
			now,
		)
		if err != nil {
			return nil, err
		}
		result.Revision, err = owner.commitPostgresPreparationRecoveryCheckpoint(
			ctx, ref, actor,
			prepared.Change,
			session,
			reloaded.GrantRevision,
			prepared.ReplayRevision,
		)
		if err != nil {
			return nil, err
		}
		result.ProtectedSourceReloaded, result.Evidence = &prepared.Reloaded, prepared.Evidence
	default:
		prepared, err := owner.changes.PrepareInterruptedPostgresReplicationProtectedSourceReloadRetry(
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
		result.ProtectedSourceReloadGrant, result.Evidence = &prepared.Grant, prepared.Evidence
	}
	return executionplan.EncodePostgresReplicationBridgeRetirementReply(request, result)
}

func (owner *InstanceRestoreWork) readPostgresProtectedSourceReloadRecoveryRequestScope(ctx context.Context,
	ref native.AttemptRef, revision int64, actor workexecution.Identity,
	history native.InterruptedPostgresReplicationProtectedSourceReload,
	claimed executionplan.PostgresReplicationProtectedSourceReloadRecovery, now time.Time,
) (*agentpb.BackingChangePostgresReplicationBridgeRetirementDelivery, error) {
	if claimed.PriorGrant.Revision == history.Reload.Revision {
		recovery := interruptedPostgresProtectedSourceReloadRecovery(history.Reload, history.ReloadEvidence,
			backingchange.PostgresReplicationProtectedSourceReloadRecoveryObservation{}, 0, workexecution.Input{})
		if claimed.Observation != nil {
			current, err := owner.changes.ReadInterruptedPostgresReplicationProtectedSourceReloadRecovery(
				ctx,
				ref,
				revision,
				actor,
				now,
			)
			if err != nil {
				return nil, err
			}
			recovery = interruptedPostgresProtectedSourceReloadRecovery(history.Reload, history.ReloadEvidence,
				current.RecoveryObservation, current.RecoveryObservationRevision, current.RecoveryObservationEvidence)
		}
		return encodeInterruptedPostgresProtectedSourceReloadRecoveryDelivery(history, actor, recovery)
	}
	if claimed.Observation != nil && claimed.PriorGrant.Revision == history.ReloadRetryPriorRevision {
		recovery := interruptedPostgresProtectedSourceReloadRecovery(
			history.ReloadRetryPrior,
			history.ReloadRetryPriorEvidence,
			history.ReloadRetryObservation,
			history.Reload.ObservationRevision,
			history.Reload.ObservationEvidence,
		)
		return encodeInterruptedPostgresProtectedSourceReloadRecoveryDelivery(history, actor, recovery)
	}
	return nil, errs.New(errs.KindStateConflict, "PostgreSQL interrupted reload recovery predecessor changed")
}
