package agent

import (
	"context"
	"time"

	"github.com/AlanD20/groundplane/internal/agent/backupruntime"
	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/infra/docker/composehelper"
)

type interruptedPostgresServingReport func(context.Context, executionplan.PostgresReplicationInterruptedStartReport) (
	executionplan.PostgresReplicationBridgeRetirementResult, error,
)

func recoverInterruptedPostgresReplicationOriginal(
	ctx context.Context,
	session *backingChangeSession,
	scope executionplan.PostgresReplicationBridgeRetirementScope,
	input composehelper.PostgresReplicationServingCreateRecoveryInput,
	create *executionplan.PostgresReplicationInterruptedCreateScope,
	request interruptedPostgresServingReport,
) error {
	start := create.Start
	retirement := start.OriginalRetirement
	if create.Grant == nil || start.Grant == nil || !start.Grant.Replay {
		return invalidInterruptedPostgresBridgeRetirement()
	}
	if retirement.Restart != nil {
		return recoverInterruptedPostgresReplicationReplacementRestart(ctx, session, scope, input, create, request)
	}
	grant := retirement.Grant
	if grant != nil {
		if !grant.Replay || grant.Basis != retirement.Basis || grant.Validate() != nil {
			return invalidInterruptedPostgresBridgeRetirement()
		}
		if time.Now().Before(grant.ExpiresAt) {
			return nil // Only the admitted worker can act while its dispatch window is open.
		}
	}
	if err := verifyInterruptedPostgresRetirementEndpoint(ctx, session, scope, input, retirement.Basis.Serving.Candidate); err != nil {
		return err
	}
	if grant == nil {
		if err := composehelper.ConfirmInterruptedPostgresReplicationOriginalRetirementReady(
			ctx, session.rollback, input, *create.Grant, *start.Grant, retirement.ServingFloor, retirement.Basis,
		); err != nil {
			return err
		}
		reply, err := request(ctx, executionplan.PostgresReplicationInterruptedStartReport{AdmitRetirement: true})
		if err != nil {
			return err
		}
		grant = reply.ServingRecoveryOriginalRetirementGrant
		if grant == nil || grant.Basis != retirement.Basis || grant.Revision != reply.Revision ||
			grant.Validate() != nil {
			return invalidInterruptedPostgresBridgeRetirement()
		}
		if grant.Replay {
			return nil // Wait for delivery of the authenticated scope containing this grant.
		}
		now := time.Now()
		if grant.AdmittedAt.Before(scope.Forward.Deadline) || now.Before(grant.AdmittedAt) ||
			!now.Before(grant.ExpiresAt) {
			return invalidInterruptedPostgresBridgeRetirement()
		}
	}
	observed, err := composehelper.RetireInterruptedPostgresReplicationOriginal(
		ctx, session.rollback, input, *create.Grant, *start.Grant, retirement.ServingFloor, *grant,
	)
	if err != nil {
		return err
	}
	if err := verifyInterruptedPostgresRetirementEndpoint(ctx, session, scope, input, retirement.Basis.Serving.Candidate); err != nil {
		return err
	}
	proof, err := observed.Reference(*grant)
	if err != nil {
		return err
	}
	reply, err := request(ctx, executionplan.PostgresReplicationInterruptedStartReport{
		RetirementGrant: grant, OriginalRetired: &observed,
	})
	if err != nil {
		return err
	}
	if reply.ServingRecoveryOriginalRetired == nil || *reply.ServingRecoveryOriginalRetired != observed ||
		reply.Revision <= grant.Revision || reply.Evidence != proof {
		return invalidInterruptedPostgresBridgeRetirement()
	}
	return nil
}

func verifyInterruptedPostgresRetirementEndpoint(
	ctx context.Context,
	session *backingChangeSession,
	scope executionplan.PostgresReplicationBridgeRetirementScope,
	input composehelper.PostgresReplicationServingCreateRecoveryInput,
	candidate executionplan.StartedBackingPostgresCandidate,
) error {
	if scope.Plan.Mode == backingchange.Direct {
		return nil // The candidate health attestation verifies the Direct endpoint.
	}
	return backupruntime.VerifyManagedPostgresEndpointServing(
		ctx, session.rollback,
		executionplan.BoundBackingChange{
			Attempt: scope.Forward, Plan: scope.Plan,
			ManagedEndpoint: input.Managed, ManagedEndpointInput: input.ManagedInput,
		},
		candidate,
	)
}
