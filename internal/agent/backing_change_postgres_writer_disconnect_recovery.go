package agent

import (
	"context"
	"time"

	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/infra/docker/composehelper"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

func recoverInterruptedPostgresWriterDisconnect(
	ctx context.Context,
	session *backingChangeSession,
	input composehelper.PostgresReplicationWriterFenceInterruptionInput,
	scope executionplan.PostgresReplicationBridgeRetirementScope,
	wire *agentpb.BackingChangePostgresReplicationBridgeRetirementScope,
) error {
	// The prior worker supplied the bounded physical preflight. The host
	// helper rechecks it inside the granted window immediately before acting.
	request, err := executionplan.EncodePostgresReplicationWriterFenceAttachedAdmissionRequest(wire)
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
	grant := reply.WriterFenceRecoveryAttachedGrant
	if grant == nil || reply.Revision != grant.Revision || !grant.ValidRecovery(scope.Forward) {
		return invalidInterruptedPostgresBridgeRetirement()
	}
	if grant.Replay {
		return nil // A canonical historical delivery will reobserve the original without dispatch.
	}
	if !time.Now().Before(grant.ExpiresAt) {
		return invalidInterruptedPostgresBridgeRetirement()
	}
	isolated, err := composehelper.DisconnectInterruptedPostgresReplicationWriter(ctx, session.rollback, input, *grant)
	if err != nil {
		return err
	}
	request, err = executionplan.EncodePostgresReplicationWriterFenceAttachedResultRequest(wire, *grant, isolated)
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
