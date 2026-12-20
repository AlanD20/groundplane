package agent

import (
	"context"
	"errors"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/infra/docker/composehelper"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

func recoverInterruptedWriterDrain(ctx context.Context, session *backingChangeSession,
	input composehelper.PostgresReplicationWriterFenceInterruptionInput,
	drain *executionplan.PostgresReplicationWriterRecoveryDrainScope,
	wire *agentpb.BackingChangePostgresReplicationBridgeRetirementScope,
) error {
	prior := drain.Grant
	var readbackErr error
	if prior != nil {
		if time.Now().Before(prior.ExpiresAt) {
			return invalidInterruptedPostgresBridgeRetirement()
		}
		// If the old dispatch finished, publish its drained proof without
		// issuing another grant. Replay never terminates sessions.
		var receipt backingchange.PostgresReplicationWriterRecoveryDrainReceipt
		receipt, readbackErr = composehelper.DrainInterruptedPostgresReplicationWriters(
			ctx, session.rollback, input, prior.Preflight, nil, *prior,
		)
		if readbackErr == nil {
			return recordInterruptedWriterDrained(ctx, session, input, wire, receipt)
		}
	}
	observed, err := composehelper.ObserveInterruptedPostgresReplicationWriterRecoveryDrain(
		ctx, session.rollback, input, drain.Baseline.Observation, prior,
	)
	if err != nil {
		return errors.Join(readbackErr, err)
	}
	request, err := executionplan.EncodePostgresReplicationWriterRecoveryDrainRequest(wire, &observed, nil)
	if err != nil {
		return err
	}
	reply, err := session.native.requestPostgresBridgeRetirement(ctx, request, input.Actor)
	if err != nil {
		return err
	}
	if reply.WriterRecoveryDrainGrant == nil {
		return invalidInterruptedPostgresBridgeRetirement()
	}
	receipt, err := composehelper.DrainInterruptedPostgresReplicationWriters(
		ctx, session.rollback, input, drain.Baseline.Observation, prior, *reply.WriterRecoveryDrainGrant,
	)
	if err != nil {
		return err
	}
	if err := recordInterruptedWriterDrained(ctx, session, input, wire, receipt); err != nil {
		return err
	}
	// Release the worker in time to advertise readiness for the cutoff.
	// The next delivery verifies this deadline against PostgreSQL's clock.
	tick := time.NewTimer(time.Until(reply.WriterRecoveryDrainGrant.ExpiresAt))
	defer tick.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-tick.C:
		return nil
	}
}

func recordInterruptedWriterDrained(ctx context.Context, session *backingChangeSession,
	input composehelper.PostgresReplicationWriterFenceInterruptionInput,
	wire *agentpb.BackingChangePostgresReplicationBridgeRetirementScope,
	receipt backingchange.PostgresReplicationWriterRecoveryDrainReceipt,
) error {
	if err := input.Fence.ConfirmClaim(ctx, input.Fence.Probe.Standby.Scope.Attempt); err != nil {
		return err
	}
	request, err := executionplan.EncodePostgresReplicationWriterRecoveryDrainRequest(wire, nil, &receipt)
	if err != nil {
		return err
	}
	reply, err := session.native.requestPostgresBridgeRetirement(ctx, request, input.Actor)
	if err != nil {
		return err
	}
	if reply.WriterRecoveryDrained == nil || !reply.WriterRecoveryDrained.Equal(receipt) {
		return invalidInterruptedPostgresBridgeRetirement()
	}
	return nil
}
