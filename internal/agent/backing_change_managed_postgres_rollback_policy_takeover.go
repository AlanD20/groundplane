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

func (workers *executionWorkers) submitManagedPostgresRollbackPolicyTakeover(
	wire *agentpb.BackingChangeManagedPostgresRollbackPolicyTakeoverDelivery,
	available int,
	logger *slog.Logger,
) error {
	session := workers.backingChanges
	if session == nil || session.native == nil || session.rollback == nil {
		return invalidManagedPostgresRollbackServingRecovery()
	}
	attempt, snapshot, scope, artifact, err := executionplan.OpenManagedPostgresRollbackPolicyTakeoverDelivery(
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
				return workers.runManagedPostgresRollbackPolicyTakeover(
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

func (workers *executionWorkers) runManagedPostgresRollbackPolicyTakeover(
	ctx context.Context,
	session *backingChangeSession,
	attempt workexecution.Attempt,
	snapshot executionplan.ManagedPostgresRollbackAssignment,
	scope executionplan.ManagedPostgresRollbackPolicyTakeoverScope,
	artifact []byte,
	job *managedPostgresRollbackServingRecoveryExecution,
) error {
	var ack *agentpb.BackingChangeManagedPostgresRollbackPolicyTakeoverAck
	defer func() { executionplan.ClearManagedPostgresRollbackPolicyTakeoverAck(ack) }()
	dispatchCtx, cancel := context.WithDeadline(ctx, scope.Recovery.ExpiresAt)
	updateErr := composehelper.ApplyManagedPostgresRollbackPolicyTakeover(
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
		func(ctx context.Context, before executionplan.ManagedPostgresRollbackServingReadback) (int64, bool, error) {
			request, err := executionplan.EncodeManagedPostgresRollbackPolicyTakeoverRequest(
				attempt,
				snapshot,
				scope,
				before,
			)
			if err != nil {
				return 0, false, err
			}
			reply, err := session.native.request(
				ctx,
				&agentpb.AgentMessage{
					Payload: &agentpb.AgentMessage_BackingChangeManagedPostgresRollbackPolicyTakeoverRequest{
						BackingChangeManagedPostgresRollbackPolicyTakeoverRequest: request,
					},
				},
				request.GetScope().GetOriginal().GetAttempt(),
				executionplan.ManagedPostgresRollbackPolicyTakeoverExchangeKind,
				"",
			)
			if err != nil {
				return 0, false, err
			}
			received := reply.GetBackingChangeManagedPostgresRollbackPolicyTakeoverAck()
			revision, fresh, err := executionplan.OpenManagedPostgresRollbackPolicyTakeoverAck(received, request)
			if err != nil {
				executionplan.ClearManagedPostgresRollbackPolicyTakeoverAck(received)
				return 0, false, err
			}
			ack = received
			return revision, fresh, nil
		},
	)
	cancel()
	clear(artifact)
	next := ack.GetServingRecovery()
	if next == nil {
		return errors.Join(updateErr, invalidManagedPostgresRollbackServingRecovery())
	}
	original, selected, grant, recovery, err := executionplan.OpenManagedPostgresRollbackServingRecoveryDelivery(
		next,
		workers.identity,
	)
	if err != nil {
		return errors.Join(updateErr, err)
	}
	readCtx, cancel := context.WithDeadline(ctx, recovery.ExpiresAt)
	defer cancel()
	if err := workers.runManagedPostgresRollbackServingRecovery(readCtx, session, original, selected, grant, recovery, job); err != nil {
		return errors.Join(updateErr, err)
	}
	return nil
}
