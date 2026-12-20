package agent

import (
	"context"
	"time"

	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/infra/docker/composehelper"
)

func recoverInterruptedPostgresReplicationReplacementRestart(
	ctx context.Context,
	session *backingChangeSession,
	scope executionplan.PostgresReplicationBridgeRetirementScope,
	input composehelper.PostgresReplicationServingCreateRecoveryInput,
	create *executionplan.PostgresReplicationInterruptedCreateScope,
	request interruptedPostgresServingReport,
) error {
	start := create.Start
	retirement := start.OriginalRetirement
	restart, original := retirement.Restart, retirement.Grant
	if original == nil || !original.Replay || original.Basis != retirement.Basis ||
		restart.OriginalRetired.Validate(*original) != nil {
		return invalidInterruptedPostgresBridgeRetirement()
	}
	grant := restart.Grant
	if grant != nil {
		if !grant.Replay || !matchesInterruptedPostgresReplacementRestartGrant(*original, restart, *grant) {
			return invalidInterruptedPostgresBridgeRetirement()
		}
		if time.Now().Before(grant.ExpiresAt) {
			return nil // The first worker still holds the dispatch window.
		}
	}
	candidate := retirement.Basis.Serving.Candidate
	if err := verifyInterruptedPostgresRetirementEndpoint(ctx, session, scope, input, candidate); err != nil {
		return err
	}
	if grant == nil {
		if err := composehelper.ConfirmInterruptedPostgresReplicationReplacementRestartReady(
			ctx, session.rollback, input, *create.Grant, *start.Grant, retirement.ServingFloor, *original, restart.OriginalRetired,
		); err != nil {
			return err
		}
		reply, err := request(ctx, executionplan.PostgresReplicationInterruptedStartReport{AdmitRestart: true})
		if err != nil {
			return err
		}
		grant = reply.ServingRecoveryReplacementRestartGrant
		if grant == nil || grant.Revision != reply.Revision ||
			!matchesInterruptedPostgresReplacementRestartGrant(*original, restart, *grant) {
			return invalidInterruptedPostgresBridgeRetirement()
		}
		if grant.Replay {
			return nil // Only the canonical delivery with the inherited grant can report a readback.
		}
		now := time.Now()
		if grant.AdmittedAt.Before(scope.Forward.Deadline) || now.Before(grant.AdmittedAt) ||
			!now.Before(grant.ExpiresAt) {
			return invalidInterruptedPostgresBridgeRetirement()
		}
	}
	observed, err := composehelper.RestoreInterruptedPostgresReplicationReplacementRestart(
		ctx, session.rollback, input, *create.Grant, *start.Grant, retirement.ServingFloor, *grant,
	)
	if err != nil {
		return err
	}
	if err := verifyInterruptedPostgresRetirementEndpoint(ctx, session, scope, input, candidate); err != nil {
		return err
	}
	proof, err := observed.Reference(*grant)
	if err != nil {
		return err
	}
	reply, err := request(ctx, executionplan.PostgresReplicationInterruptedStartReport{
		RestartGrant: grant, ReplacementRestarted: &observed,
	})
	if err != nil {
		return err
	}
	if reply.ServingRecoveryReplacementRestarted == nil || *reply.ServingRecoveryReplacementRestarted != observed ||
		reply.Revision <= grant.Revision || reply.Evidence != proof {
		return invalidInterruptedPostgresBridgeRetirement()
	}
	return nil
}

func matchesInterruptedPostgresReplacementRestartGrant(
	original executionplan.PostgresReplicationOriginalRetirementGrant,
	restart *executionplan.PostgresReplicationInterruptedReplacementRestartScope,
	grant executionplan.PostgresReplicationReplacementRestartGrant,
) bool {
	return grant.Validate() == nil && grant.OriginalGrant == original &&
		grant.OriginalRetired == restart.OriginalRetired && grant.OriginalRetiredRevision == restart.OriginalRetiredRevision &&
		grant.OriginalRetiredProof == restart.OriginalRetiredProof
}
