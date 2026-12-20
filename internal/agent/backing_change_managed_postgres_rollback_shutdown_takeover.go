package agent

import (
	"context"
	"errors"
	"log/slog"
	"time"

	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/docker/composehelper"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

func (workers *executionWorkers) submitManagedPostgresRollbackShutdownTakeover(
	wire *agentpb.BackingChangeManagedPostgresRollbackShutdownTakeoverDelivery,
	available int,
	logger *slog.Logger,
) error {
	session := workers.backingChanges
	if session == nil || session.native == nil || session.rollback == nil {
		return invalidManagedPostgresRollbackServingRecovery()
	}
	attempt, snapshot, admission, scope, err := executionplan.OpenManagedPostgresRollbackShutdownTakeoverDelivery(
		wire,
		workers.identity,
	)
	if err != nil {
		return err
	}
	if !time.Now().Before(scope.Recovery.ExpiresAt) {
		return invalidManagedPostgresRollbackServingRecovery()
	}
	return workers.startManagedPostgresRollbackRecovery(
		attempt,
		wire,
		available,
		logger,
		func() managedPostgresRollbackRecoveryRunner {
			return func(ctx context.Context, job *managedPostgresRollbackServingRecoveryExecution) error {
				return workers.runManagedPostgresRollbackShutdownTakeover(
					ctx,
					session,
					attempt,
					snapshot,
					admission,
					scope,
					job,
				)
			}
		},
	)
}

func (workers *executionWorkers) runManagedPostgresRollbackShutdownTakeover(
	ctx context.Context,
	session *backingChangeSession,
	attempt workexecution.Attempt,
	snapshot executionplan.ManagedPostgresRollbackAssignment,
	admission executionplan.ManagedPostgresRollbackFenceAdmission,
	scope executionplan.ManagedPostgresRollbackShutdownTakeoverScope,
	job *managedPostgresRollbackServingRecoveryExecution,
) error {
	var ack *agentpb.BackingChangeManagedPostgresRollbackShutdownTakeoverAck
	defer func() { executionplan.ClearManagedPostgresRollbackShutdownTakeoverAck(ack) }()
	dispatchCtx, cancel := context.WithDeadline(ctx, scope.Recovery.ExpiresAt)
	updateErr := composehelper.ApplyManagedPostgresRollbackShutdownTakeover(
		dispatchCtx,
		session.rollback,
		composehelper.ManagedPostgresRollbackFenceInput{
			Attempt:    attempt,
			Assignment: snapshot,
			VolumeRoot: session.volumeRoot,
		},
		composehelper.ManagedPostgresRollbackFenceGrant{
			Effect:     admission.Effect,
			Revision:   admission.Revision,
			AdmittedAt: admission.AdmittedAt,
			Replay:     true,
		},
		scope,
		func(ctx context.Context) (int64, bool, error) {
			request, err := executionplan.EncodeManagedPostgresRollbackShutdownTakeoverRequest(
				attempt,
				snapshot,
				admission,
				scope,
			)
			if err != nil {
				return 0, false, err
			}
			reply, err := session.native.request(
				ctx,
				&agentpb.AgentMessage{
					Payload: &agentpb.AgentMessage_BackingChangeManagedPostgresRollbackShutdownTakeoverRequest{
						BackingChangeManagedPostgresRollbackShutdownTakeoverRequest: request,
					},
				},
				request.GetScope().GetOriginal().GetAttempt(),
				executionplan.ManagedPostgresRollbackShutdownTakeoverExchangeKind,
				"",
			)
			if err != nil {
				return 0, false, err
			}
			received := reply.GetBackingChangeManagedPostgresRollbackShutdownTakeoverAck()
			revision, fresh, err := executionplan.OpenManagedPostgresRollbackShutdownTakeoverAck(received, request)
			if err != nil {
				executionplan.ClearManagedPostgresRollbackShutdownTakeoverAck(received)
				return 0, false, err
			}
			ack = received
			return revision, fresh, nil
		},
	)
	cancel()
	next := ack.GetFencedRecovery()
	if next == nil {
		return errors.Join(updateErr, invalidManagedPostgresRollbackServingRecovery())
	}
	original, selected, grant, recovery, err := executionplan.OpenManagedPostgresRollbackFencedRecoveryDelivery(
		next,
		workers.identity,
	)
	if err != nil {
		return errors.Join(updateErr, err)
	}
	if err := workers.runManagedPostgresRollbackFencedRecovery(ctx, session, original, selected, grant, recovery, job); err != nil {
		return errors.Join(updateErr, err)
	}
	return nil
}
