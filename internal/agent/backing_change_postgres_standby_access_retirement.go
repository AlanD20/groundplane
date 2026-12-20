package agent

import (
	"context"
	"errors"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/infra/docker/composehelper"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

func (workers *executionWorkers) retireInterruptedPostgresReplicationStandbyAccess(
	ctx context.Context,
	session *backingChangeSession,
	slot composehelper.PostgresReplicationSlotInput,
	scope executionplan.PostgresReplicationBridgeRetirementScope,
	wire *agentpb.BackingChangePostgresReplicationBridgeRetirementScope,
) error {
	protected := scope.ProtectedSourceRecovery
	if protected == nil || protected.Standby == nil || protected.Standby.Removal == nil ||
		protected.Standby.Removal.Access == nil {
		return invalidInterruptedPostgresBridgeRetirement()
	}
	access := protected.Standby.Removal.Access
	return workers.withInterruptedPostgresReplicationStandby(
		ctx,
		session,
		slot,
		scope,
		func(ctx context.Context, input composehelper.PostgresReplicationStandbyInterruptionInput, confirmSeed func(context.Context) error) error {
			grant, readback, err := resolveInterruptedPostgresStandbyAccessRetirement(
				ctx,
				session,
				input,
				wire,
				access,
				confirmSeed,
			)
			if err != nil {
				return err
			}
			var retired backingchange.PostgresReplicationStandbyAccessRetired
			if readback != nil {
				retired = *readback
			} else {
				retired, err = composehelper.RetireInterruptedPostgresReplicationStandbyAccess(
					ctx, session.rollback, input, access.RemovalGrant, grant, confirmSeed,
				)
				if err != nil {
					return err
				}
			}
			if err := retired.Validate(grant, access.RemovalGrant, scope.Forward, input.Create, input.Created, input.CreatedRevision,
				input.Launch.Launch, input.Launch.Revision, scope.Replacement); err != nil {
				return err
			}
			if err := confirmSeed(ctx); err != nil {
				return err
			}
			report, err := executionplan.EncodePostgresReplicationStandbyAccessRetirementRequest(wire, &retired)
			if err != nil {
				return err
			}
			result, err := session.native.requestPostgresBridgeRetirement(ctx, report, scope.Replacement)
			if err != nil {
				return err
			}
			if result.StandbyAccessRetired == nil || *result.StandbyAccessRetired != retired ||
				result.Revision <= grant.Revision {
				return invalidInterruptedPostgresBridgeRetirement()
			}
			return nil
		},
	)
}

func resolveInterruptedPostgresStandbyAccessRetirement(
	ctx context.Context,
	session *backingChangeSession,
	input composehelper.PostgresReplicationStandbyInterruptionInput,
	wire *agentpb.BackingChangePostgresReplicationBridgeRetirementScope,
	access *executionplan.PostgresReplicationStandbyAccessRetirement,
	confirmSeed func(context.Context) error,
) (backingchange.PostgresReplicationStandbyAccessRetirementGrant, *backingchange.PostgresReplicationStandbyAccessRetired, error) {
	var zero backingchange.PostgresReplicationStandbyAccessRetirementGrant
	if access.Retry == nil {
		request, err := executionplan.EncodePostgresReplicationStandbyAccessRetirementRequest(wire, nil)
		if err != nil {
			return zero, nil, err
		}
		result, err := session.native.requestPostgresBridgeRetirement(ctx, request, input.Actor)
		if err != nil {
			return zero, nil, err
		}
		grant := result.StandbyAccessRetirementGrant
		if grant == nil || grant.Retry != nil && !grant.Replay || !standbyAccessGrantMatchesRemoval(*grant, access) {
			return zero, nil, invalidInterruptedPostgresBridgeRetirement()
		}
		return *grant, nil, nil
	}
	prior := access.Retry.PriorGrant
	if !prior.Replay || !standbyAccessGrantMatchesRemoval(prior, access) {
		return zero, nil, invalidInterruptedPostgresBridgeRetirement()
	}
	retired, readbackErr := composehelper.RetireInterruptedPostgresReplicationStandbyAccess(
		ctx, session.rollback, input, access.RemovalGrant, prior, confirmSeed,
	)
	if readbackErr == nil {
		return prior, &retired, nil
	}
	if ctx.Err() != nil {
		return zero, nil, errors.Join(readbackErr, ctx.Err())
	}
	observed, err := composehelper.ObserveInterruptedPostgresReplicationStandbyAccessRetirement(
		ctx, session.rollback, input, access.RemovalGrant, prior, confirmSeed,
	)
	if err != nil {
		return zero, nil, errors.Join(readbackErr, err)
	}
	request, err := executionplan.EncodePostgresReplicationStandbyAccessRetryRequest(wire, observed)
	if err != nil {
		return zero, nil, err
	}
	result, err := session.native.requestPostgresBridgeRetirement(ctx, request, input.Actor)
	if err != nil {
		return zero, nil, err
	}
	grant := result.StandbyAccessRetirementGrant
	if grant == nil || !standbyAccessGrantMatchesRemoval(*grant, access) ||
		grant.Retry == nil || *grant.Retry != observed || grant.Retry.PreviousGrantRevision != prior.Revision ||
		grant.RetryRevision != result.Revision || grant.Revision != result.Revision || grant.RetryEvidence != result.Evidence {
		return zero, nil, invalidInterruptedPostgresBridgeRetirement()
	}
	return *grant, nil, nil
}

func standbyAccessGrantMatchesRemoval(
	grant backingchange.PostgresReplicationStandbyAccessRetirementGrant,
	access *executionplan.PostgresReplicationStandbyAccessRetirement,
) bool {
	return grant.RemovedRevision == access.RemovedRevision && grant.RemovedEvidence == access.RemovedEvidence &&
		grant.Removed.GrantRevision == access.Removed.GrantRevision && grant.Removed.Actor == access.Removed.Actor &&
		grant.Removed.Observation.Equal(access.Removed.Observation)
}
