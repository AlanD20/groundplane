package agent

import (
	"context"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/infra/docker/composehelper"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

func (workers *executionWorkers) stopInterruptedPostgresReplicationStandby(
	ctx context.Context,
	session *backingChangeSession,
	slot composehelper.PostgresReplicationSlotInput,
	scope executionplan.PostgresReplicationBridgeRetirementScope,
	wire *agentpb.BackingChangePostgresReplicationBridgeRetirementScope,
) error {
	protected := scope.ProtectedSourceRecovery
	if protected == nil || protected.Standby == nil || protected.Standby.Stop == nil {
		return invalidInterruptedPostgresBridgeRetirement()
	}
	before := protected.Standby.Stop
	return workers.withInterruptedPostgresReplicationStandby(
		ctx,
		session,
		slot,
		scope,
		func(ctx context.Context, input composehelper.PostgresReplicationStandbyInterruptionInput, confirmSeed func(context.Context) error) error {
			grant, readback, err := resolveInterruptedPostgresStandbyStop(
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
			var stopped backingchange.PostgresReplicationStandbyStopped
			if readback != nil {
				stopped = *readback
			} else {
				stopped, err = composehelper.StopInterruptedPostgresReplicationStandby(ctx, session.rollback, input, grant, confirmSeed)
				if err != nil {
					return err
				}
			}
			if err := stopped.Validate(grant, scope.Forward, input.Create, input.Created, input.CreatedRevision,
				input.Launch.Launch, input.Launch.Revision, scope.Replacement); err != nil {
				return err
			}
			if err := confirmSeed(ctx); err != nil {
				return err
			}
			report, err := executionplan.EncodePostgresReplicationStandbyStopRequest(wire, &stopped)
			if err != nil {
				return err
			}
			result, err := session.native.requestPostgresBridgeRetirement(ctx, report, scope.Replacement)
			if err != nil {
				return err
			}
			accepted := result.StandbyStopped
			if accepted == nil || accepted.GrantRevision != stopped.GrantRevision || accepted.Actor != stopped.Actor ||
				!accepted.Observation.Equal(stopped.Observation) || result.Revision <= grant.Revision {
				return invalidInterruptedPostgresBridgeRetirement()
			}
			return nil
		},
	)
}

func resolveInterruptedPostgresStandbyStop(
	ctx context.Context,
	session *backingChangeSession,
	input composehelper.PostgresReplicationStandbyInterruptionInput,
	wire *agentpb.BackingChangePostgresReplicationBridgeRetirementScope,
	before *executionplan.PostgresReplicationStandbyStop,
	confirmSeed func(context.Context) error,
) (backingchange.PostgresReplicationStandbyStopGrant, *backingchange.PostgresReplicationStandbyStopped, error) {
	var zero backingchange.PostgresReplicationStandbyStopGrant
	if before.Retry == nil {
		request, err := executionplan.EncodePostgresReplicationStandbyStopRequest(wire, nil)
		if err != nil {
			return zero, nil, err
		}
		result, err := session.native.requestPostgresBridgeRetirement(ctx, request, input.Actor)
		if err != nil {
			return zero, nil, err
		}
		grant := result.StandbyStopGrant
		if grant == nil || grant.PriorGrantRevision != 0 || grant.ObservationRevision != before.Revision ||
			!grant.Observation.Equal(before.Observation) {
			return zero, nil, invalidInterruptedPostgresBridgeRetirement()
		}
		return *grant, nil, nil
	}
	prior := before.Retry.PriorGrant
	if !prior.Replay {
		return zero, nil, invalidInterruptedPostgresBridgeRetirement()
	}
	observed, err := composehelper.ObserveInterruptedPostgresReplicationStandby(
		ctx,
		session.rollback,
		input,
		confirmSeed,
	)
	if err != nil {
		return zero, nil, err
	}
	if observed.ObservedAt.Before(prior.ExpiresAt) {
		return zero, nil, invalidInterruptedPostgresBridgeRetirement()
	}
	if observed.State == backingchange.PostgresReplicationStandbyExited {
		return prior, &backingchange.PostgresReplicationStandbyStopped{
			GrantRevision: prior.Revision, Actor: input.Actor, Observation: observed,
		}, nil
	}
	expected := prior.Observation
	expected.ObservedAt = observed.ObservedAt
	if !observed.Equal(expected) {
		return zero, nil, invalidInterruptedPostgresBridgeRetirement()
	}
	request, err := executionplan.EncodePostgresReplicationStandbyStopRetryRequest(wire, observed)
	if err != nil {
		return zero, nil, err
	}
	result, err := session.native.requestPostgresBridgeRetirement(ctx, request, input.Actor)
	if err != nil {
		return zero, nil, err
	}
	grant := result.StandbyStopGrant
	if grant == nil || grant.PriorGrantRevision != prior.Revision ||
		grant.ObservationRevision != prior.ObservationRevision ||
		!grant.Observation.Equal(observed) {
		return zero, nil, invalidInterruptedPostgresBridgeRetirement()
	}
	return *grant, nil, nil
}
