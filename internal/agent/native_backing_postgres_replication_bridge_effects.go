package agent

import (
	"context"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/runner"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/agentworkjournal"
	"github.com/AlanD20/groundplane/internal/infra/docker/composehelper"
)

func (exchange *nativeExchange) postgresReplicationBridgeEffects(
	attempt workexecution.Attempt,
	input nativePostgresBridgeInput,
	taskRunner runner.Runner,
) nativePostgresBridgeEffects {
	var created composehelper.PostgresReplicationCreatedPrivateBridge
	if input.Created != nil {
		created = composehelper.PostgresReplicationCreatedPrivateBridge(*input.Created.Receipt.Created)
	}
	spec := input.Spec
	return nativePostgresBridgeEffects{
		prepare: func(ctx context.Context) (backingchange.PostgresReplicationPrivateBridgePreflight, error) {
			var observed composehelper.PostgresReplicationPrivateBridgePreflight
			var err error
			if input.Action == backingchange.PostgresReplicationBridgeCreate {
				observed, err = composehelper.PreparePostgresReplicationPrivateBridgeCreate(ctx, taskRunner, spec)
			} else {
				observed, err = composehelper.PreparePostgresReplicationPrivateBridgeAttach(ctx, taskRunner, spec, created)
			}
			if err != nil {
				return backingchange.PostgresReplicationPrivateBridgePreflight{}, err
			}
			return backingchange.PostgresReplicationPrivateBridgePreflight{
				Action:                backingchange.PostgresReplicationBridgeAction(observed.Action),
				Scope:                 observed.Scope,
				Source:                observed.Source,
				NetworkID:             observed.NetworkID,
				CreateRevision:        observed.CreateRevision,
				ServingNetworksSHA256: observed.ServingNetworksSHA256,
				ObservedAt:            observed.ObservedAt,
			}, nil
		},
		grant: func(ctx context.Context, request executionplan.PostgresReplicationBridgeRequest) (backingchange.PostgresReplicationPrivateBridgeGrant, error) {
			return exchange.postgresReplicationBridgeGrant(ctx, attempt, request)
		},
		receipt: func(ctx context.Context, request executionplan.PostgresReplicationBridgeRequest) (executionplan.PostgresReplicationBridgeAcknowledgment, error) {
			return exchange.postgresReplicationBridgeReceipt(ctx, attempt, request)
		},
		create: func(ctx context.Context, grant backingchange.PostgresReplicationPrivateBridgeGrant) (string, error) {
			if err := exchange.ctx.Err(); err != nil {
				return "", err
			}
			if exchange.journal == nil {
				return "", invalidNativePostgresReplicationBridge()
			}
			custody := agentworkjournal.PostgresReplicationBridgeCustody{
				VerifyCandidateRevision: input.VerifyCandidateRevision, Grant: grant,
			}
			fresh, err := exchange.journal.RetainPostgresReplicationBridge(ctx, attempt, custody)
			if err != nil {
				return "", err
			}
			if !fresh {
				return "", invalidNativePostgresReplicationBridge()
			}
			id, err := composehelper.DispatchPostgresReplicationPrivateBridgeCreate(
				ctx,
				taskRunner,
				spec,
				nativePostgresPhysicalBridgeGrant(grant),
			)
			if err != nil {
				return "", err
			}
			custody.NetworkID = id
			retain, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
			defer cancel()
			_, err = exchange.journal.RetainPostgresReplicationBridge(retain, attempt, custody)
			return id, err
		},
		attach: func(ctx context.Context, grant backingchange.PostgresReplicationPrivateBridgeGrant) (bool, error) {
			if err := exchange.ctx.Err(); err != nil {
				return false, err
			}
			return composehelper.DispatchPostgresReplicationPrivateBridgeAttach(
				ctx,
				taskRunner,
				spec,
				created,
				nativePostgresPhysicalBridgeGrant(grant),
			)
		},
		observeCreated: func(ctx context.Context, grant backingchange.PostgresReplicationPrivateBridgeGrant, id string) (backingchange.PostgresReplicationCreatedPrivateBridge, error) {
			report, err := composehelper.ObserveCreatedPostgresReplicationPrivateBridge(
				ctx,
				taskRunner,
				spec,
				nativePostgresPhysicalBridgeGrant(grant),
				id,
			)
			return backingchange.PostgresReplicationCreatedPrivateBridge(report), err
		},
		observeAttached: func(ctx context.Context, grant backingchange.PostgresReplicationPrivateBridgeGrant) (backingchange.PostgresReplicationAttachedPrivateBridge, error) {
			report, err := composehelper.ObserveAttachedPostgresReplicationPrivateBridge(
				ctx,
				taskRunner,
				spec,
				created,
				nativePostgresPhysicalBridgeGrant(grant),
			)
			if err != nil {
				return backingchange.PostgresReplicationAttachedPrivateBridge{}, err
			}
			return backingchange.PostgresReplicationAttachedPrivateBridge{
				Created:          backingchange.PostgresReplicationCreatedPrivateBridge(report.Created),
				AttachRevision:   report.AttachRevision,
				SourceEndpointID: report.SourceEndpointID,
				ObservedAt:       report.ObservedAt,
			}, nil
		},
	}
}

func nativePostgresPhysicalBridgeGrant(
	grant backingchange.PostgresReplicationPrivateBridgeGrant,
) composehelper.PostgresReplicationPrivateBridgeGrant {
	preflight := grant.Preflight
	return composehelper.PostgresReplicationPrivateBridgeGrant{
		Revision:   grant.Revision,
		AdmittedAt: grant.AdmittedAt,
		ExpiresAt:  grant.ExpiresAt,
		Replay:     grant.Replay,
		Preflight: composehelper.PostgresReplicationPrivateBridgePreflight{
			Action:                composehelper.PostgresReplicationBridgeAction(preflight.Action),
			Scope:                 preflight.Scope,
			Source:                preflight.Source,
			NetworkID:             preflight.NetworkID,
			CreateRevision:        preflight.CreateRevision,
			ServingNetworksSHA256: preflight.ServingNetworksSHA256,
			ObservedAt:            preflight.ObservedAt,
		},
	}
}
