package agent

import (
	"context"
	"time"

	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/infra/docker/composehelper"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

func recoverInterruptedPostgresWriterDisconnectRetry(
	ctx context.Context,
	session *backingChangeSession,
	input composehelper.PostgresReplicationWriterFenceInterruptionInput,
	scope executionplan.PostgresReplicationBridgeRetirementScope,
	wire *agentpb.BackingChangePostgresReplicationBridgeRetirementScope,
) error {
	request, err := executionplan.EncodePostgresReplicationWriterDisconnectRetryAdmissionRequest(wire)
	if err != nil {
		return err
	}
	if err := input.Fence.ConfirmClaim(ctx, scope.Forward); err != nil {
		return err
	}
	reply, err := session.native.requestPostgresBridgeRetirement(ctx, request, scope.Replacement)
	if err != nil {
		return err
	}
	grant := reply.WriterFenceRecoveryDisconnectRetryGrant
	if grant == nil || reply.Revision != grant.Revision || !grant.Valid(scope.Forward) ||
		grant.OriginalGrant != input.Grant {
		return invalidInterruptedPostgresBridgeRetirement()
	}
	if grant.Replay {
		return nil // Observe on a canonical historical delivery instead of repeating the disconnect.
	}
	if !time.Now().Before(grant.ExpiresAt) {
		return invalidInterruptedPostgresBridgeRetirement()
	}
	isolated, err := composehelper.RetryInterruptedPostgresReplicationWriterDisconnect(
		ctx,
		session.rollback,
		input,
		*grant,
	)
	if err != nil {
		return err
	}
	request, err = executionplan.EncodePostgresReplicationWriterDisconnectRetryResultRequest(wire, *grant, isolated)
	if err != nil {
		return err
	}
	if err := input.Fence.ConfirmClaim(ctx, scope.Forward); err != nil {
		return err
	}
	reply, err = session.native.requestPostgresBridgeRetirement(ctx, request, scope.Replacement)
	if err != nil {
		return err
	}
	if reply.WriterFenceRecoveryObservation == nil || !reply.WriterFenceRecoveryObservation.Equal(isolated) ||
		reply.Revision <= grant.Revision {
		return invalidInterruptedPostgresBridgeRetirement()
	}
	return nil
}
