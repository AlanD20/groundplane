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

func (workers *executionWorkers) submitManagedPostgresRollbackStartTakeover(
	wire *agentpb.BackingChangeManagedPostgresRollbackStartTakeoverDelivery,
	available int,
	logger *slog.Logger,
) error {
	session := workers.backingChanges
	if session == nil || session.native == nil || session.rollback == nil {
		return invalidManagedPostgresRollbackServingRecovery()
	}
	attempt, snapshot, scope, artifact, err := executionplan.OpenManagedPostgresRollbackStartTakeoverDelivery(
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
				return workers.runManagedPostgresRollbackStartTakeover(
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

func (workers *executionWorkers) runManagedPostgresRollbackStartTakeover(
	ctx context.Context,
	session *backingChangeSession,
	attempt workexecution.Attempt,
	snapshot executionplan.ManagedPostgresRollbackAssignment,
	scope executionplan.ManagedPostgresRollbackStartTakeoverScope,
	artifact []byte,
	job *managedPostgresRollbackServingRecoveryExecution,
) error {
	var ack *agentpb.BackingChangeManagedPostgresRollbackStartTakeoverAck
	defer func() { executionplan.ClearManagedPostgresRollbackStartTakeoverAck(ack) }()
	dispatchCtx, cancel := context.WithDeadline(ctx, scope.Recovery.ExpiresAt)
	updateErr := composehelper.ApplyManagedPostgresRollbackStartTakeover(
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
			request, err := executionplan.EncodeManagedPostgresRollbackStartTakeoverRequest(attempt, snapshot, scope)
			if err != nil {
				return 0, false, err
			}
			reply, err := session.native.request(
				ctx,
				&agentpb.AgentMessage{
					Payload: &agentpb.AgentMessage_BackingChangeManagedPostgresRollbackStartTakeoverRequest{
						BackingChangeManagedPostgresRollbackStartTakeoverRequest: request,
					},
				},
				request.GetScope().GetOriginal().GetAttempt(),
				executionplan.ManagedPostgresRollbackStartTakeoverExchangeKind,
				"",
			)
			if err != nil {
				return 0, false, err
			}
			received := reply.GetBackingChangeManagedPostgresRollbackStartTakeoverAck()
			revision, fresh, err := executionplan.OpenManagedPostgresRollbackStartTakeoverAck(received, request)
			if err != nil {
				executionplan.ClearManagedPostgresRollbackStartTakeoverAck(received)
				return 0, false, err
			}
			ack = received
			return revision, fresh, nil
		},
	)
	cancel()
	clear(artifact)
	next := ack.GetStartedRecovery()
	if next == nil {
		return errors.Join(updateErr, invalidManagedPostgresRollbackServingRecovery())
	}
	original, selected, grant, recovery, err := executionplan.OpenManagedPostgresRollbackStartedRecoveryDelivery(
		next,
		workers.identity,
	)
	if err != nil {
		return errors.Join(updateErr, err)
	}
	if err := workers.runManagedPostgresRollbackStartedRecovery(ctx, session, original, selected, grant, recovery, job); err != nil {
		return errors.Join(updateErr, err)
	}
	return nil
}
