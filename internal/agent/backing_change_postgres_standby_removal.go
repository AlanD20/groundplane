package agent

import (
	"context"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/infra/docker/composehelper"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

func (workers *executionWorkers) removeInterruptedPostgresReplicationStandby(
	ctx context.Context,
	session *backingChangeSession,
	slot composehelper.PostgresReplicationSlotInput,
	scope executionplan.PostgresReplicationBridgeRetirementScope,
	wire *agentpb.BackingChangePostgresReplicationBridgeRetirementScope,
) error {
	protected := scope.ProtectedSourceRecovery
	if protected == nil || protected.Standby == nil || protected.Standby.Removal == nil ||
		protected.Standby.Stop != nil {
		return invalidInterruptedPostgresBridgeRetirement()
	}
	before := protected.Standby.Removal
	return workers.withInterruptedPostgresReplicationStandby(
		ctx,
		session,
		slot,
		scope,
		func(ctx context.Context, input composehelper.PostgresReplicationStandbyInterruptionInput, confirmSeed func(context.Context) error) error {
			grant, readback, err := resolveInterruptedPostgresStandbyRemoval(
				ctx,
				session,
				input,
				wire,
				before,
				confirmSeed,
			)
			if err != nil {
				return err
			}
			var removed backingchange.PostgresReplicationStandbyRemoved
			if readback != nil {
				removed = *readback
			} else {
				removed, err = composehelper.RemoveInterruptedPostgresReplicationStandby(ctx, session.rollback, input, grant, confirmSeed)
				if err != nil {
					return err
				}
			}
			if err := removed.Validate(grant, scope.Forward, input.Create, input.Created, input.CreatedRevision,
				input.Launch.Launch, input.Launch.Revision, scope.Replacement); err != nil {
				return err
			}
			if err := confirmSeed(ctx); err != nil {
				return err
			}
			report, err := executionplan.EncodePostgresReplicationStandbyRemovalRequest(wire, &removed)
			if err != nil {
				return err
			}
			result, err := session.native.requestPostgresBridgeRetirement(ctx, report, scope.Replacement)
			if err != nil {
				return err
			}
			accepted := result.StandbyRemoved
			if accepted == nil || accepted.GrantRevision != removed.GrantRevision || accepted.Actor != removed.Actor ||
				!accepted.Observation.Equal(removed.Observation) || result.Revision <= grant.Revision {
				return invalidInterruptedPostgresBridgeRetirement()
			}
			return nil
		},
	)
}

func resolveInterruptedPostgresStandbyRemoval(
	ctx context.Context,
	session *backingChangeSession,
	input composehelper.PostgresReplicationStandbyInterruptionInput,
	wire *agentpb.BackingChangePostgresReplicationBridgeRetirementScope,
	before *executionplan.PostgresReplicationStandbyRemoval,
	confirmSeed func(context.Context) error,
) (backingchange.PostgresReplicationStandbyRemovalGrant, *backingchange.PostgresReplicationStandbyRemoved, error) {
	var zero backingchange.PostgresReplicationStandbyRemovalGrant
	if before.Retry == nil {
		request, err := executionplan.EncodePostgresReplicationStandbyRemovalRequest(wire, nil)
		if err != nil {
			return zero, nil, err
		}
		result, err := session.native.requestPostgresBridgeRetirement(ctx, request, input.Actor)
		if err != nil {
			return zero, nil, err
		}
		grant := result.StandbyRemovalGrant
		if grant == nil || grant.PriorGrantRevision != 0 || grant.CustodyRevision != before.Revision ||
			!grant.Observation.Equal(before.Observation) {
			return zero, nil, invalidInterruptedPostgresBridgeRetirement()
		}
		return *grant, nil, nil
	}
	prior := before.Retry.PriorGrant
	retry, removed, err := composehelper.ObserveInterruptedPostgresReplicationStandbyRemovalRetry(
		ctx, session.rollback, input, prior, confirmSeed,
	)
	if err != nil {
		return zero, nil, err
	}
	if removed != nil {
		return prior, removed, nil
	}
	if retry == nil {
		return zero, nil, invalidInterruptedPostgresBridgeRetirement()
	}
	request, err := executionplan.EncodePostgresReplicationStandbyRemovalRetryRequest(wire, *retry)
	if err != nil {
		return zero, nil, err
	}
	result, err := session.native.requestPostgresBridgeRetirement(ctx, request, input.Actor)
	if err != nil {
		return zero, nil, err
	}
	grant := result.StandbyRemovalGrant
	if grant == nil || grant.PriorGrantRevision != prior.Revision || grant.CustodyRevision != prior.CustodyRevision ||
		!grant.Observation.Equal(retry.Observation) {
		return zero, nil, invalidInterruptedPostgresBridgeRetirement()
	}
	return *grant, nil, nil
}
