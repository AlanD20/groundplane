package agent

import (
	"context"
	"errors"
	"log/slog"
	"slices"
	"time"

	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/docker/composehelper"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

func (workers *executionWorkers) submitManagedPostgresRollbackSwitchTakeover(
	wire *agentpb.BackingChangeManagedPostgresRollbackSwitchTakeoverDelivery,
	available int,
	logger *slog.Logger,
) error {
	session := workers.backingChanges
	if session == nil || session.native == nil || session.rollback == nil {
		return invalidManagedPostgresRollbackServingRecovery()
	}
	attempt, snapshot, scope, artifact, err := executionplan.OpenManagedPostgresRollbackSwitchTakeoverDelivery(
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
			artifact = slices.Clone(artifact)
			return func(ctx context.Context, job *managedPostgresRollbackServingRecoveryExecution) error {
				defer clear(artifact)
				return workers.runManagedPostgresRollbackSwitchTakeover(
					ctx,
					session,
					attempt,
					snapshot,
					scope,
					artifact,
					job,
				)
			}
		},
	)
}

func (workers *executionWorkers) runManagedPostgresRollbackSwitchTakeover(
	ctx context.Context,
	session *backingChangeSession,
	attempt workexecution.Attempt,
	snapshot executionplan.ManagedPostgresRollbackAssignment,
	scope executionplan.ManagedPostgresRollbackSwitchTakeoverScope,
	artifact []byte,
	job *managedPostgresRollbackServingRecoveryExecution,
) error {
	var ack *agentpb.BackingChangeManagedPostgresRollbackSwitchTakeoverAck
	defer func() { executionplan.ClearManagedPostgresRollbackSwitchTakeoverAck(ack) }()
	dispatchCtx, cancel := context.WithDeadline(ctx, scope.Recovery.ExpiresAt)
	updateErr := composehelper.ApplyManagedPostgresRollbackSwitchTakeover(
		dispatchCtx,
		session.rollback,
		composehelper.ManagedPostgresRollbackFenceInput{
			Attempt:    attempt,
			Assignment: snapshot,
			VolumeRoot: session.volumeRoot,
		},
		artifact,
		scope.AnchorRevision,
		scope.AnchorAt,
		scope.Recovery,
		func(ctx context.Context) (int64, bool, error) {
			request, err := executionplan.EncodeManagedPostgresRollbackSwitchTakeoverRequest(attempt, snapshot, scope)
			if err != nil {
				return 0, false, err
			}
			reply, err := session.native.request(
				ctx,
				&agentpb.AgentMessage{
					Payload: &agentpb.AgentMessage_BackingChangeManagedPostgresRollbackSwitchTakeoverRequest{
						BackingChangeManagedPostgresRollbackSwitchTakeoverRequest: request,
					},
				},
				request.GetScope().GetOriginal().GetAttempt(),
				executionplan.ManagedPostgresRollbackSwitchTakeoverExchangeKind,
				"",
			)
			if err != nil {
				return 0, false, err
			}
			received := reply.GetBackingChangeManagedPostgresRollbackSwitchTakeoverAck()
			revision, fresh, err := executionplan.OpenManagedPostgresRollbackSwitchTakeoverAck(received, request)
			if err != nil {
				executionplan.ClearManagedPostgresRollbackSwitchTakeoverAck(received)
				return 0, false, err
			}
			ack = received
			return revision, fresh, nil
		},
	)
	cancel()
	clear(artifact)
	next := ack.GetSwitchRecovery()
	if next == nil {
		return errors.Join(updateErr, invalidManagedPostgresRollbackServingRecovery())
	}
	original, selected, grant, recovery, err := executionplan.OpenManagedPostgresRollbackSwitchRecoveryDelivery(
		next,
		workers.identity,
	)
	if err != nil {
		return errors.Join(updateErr, err)
	}
	if err := workers.runManagedPostgresRollbackSwitchRecovery(ctx, session, original, selected, grant, recovery, next.GetConverge(), job); err != nil {
		return errors.Join(updateErr, err)
	}
	return nil
}
