package agent

import (
	"context"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/pkg/errs"
)

type nativePostgresBridgeEffects struct {
	prepare         func(context.Context) (backingchange.PostgresReplicationPrivateBridgePreflight, error)
	grant           func(context.Context, executionplan.PostgresReplicationBridgeRequest) (backingchange.PostgresReplicationPrivateBridgeGrant, error)
	receipt         func(context.Context, executionplan.PostgresReplicationBridgeRequest) (executionplan.PostgresReplicationBridgeAcknowledgment, error)
	create          func(context.Context, backingchange.PostgresReplicationPrivateBridgeGrant) (string, error)
	attach          func(context.Context, backingchange.PostgresReplicationPrivateBridgeGrant) (bool, error)
	observeCreated  func(context.Context, backingchange.PostgresReplicationPrivateBridgeGrant, string) (backingchange.PostgresReplicationCreatedPrivateBridge, error)
	observeAttached func(context.Context, backingchange.PostgresReplicationPrivateBridgeGrant) (backingchange.PostgresReplicationAttachedPrivateBridge, error)
}

func runNativePostgresBridgePhase(
	ctx context.Context,
	input nativePostgresBridgeInput,
	request executionplan.PostgresReplicationBridgeRequest,
	effects nativePostgresBridgeEffects,
) (nativePostgresBridgeReadback, error) {
	var zero nativePostgresBridgeReadback
	switch input.Phase {
	case nativePostgresBridgeReadReceipt:
		return reopenNativePostgresBridgeReceipt(ctx, input, request, effects)
	case nativePostgresBridgeRedeliver:
		return publishNativePostgresBridgeReceipt(
			ctx,
			input,
			request,
			effects,
			nativePostgresBridgeReadback{Report: input.RetainedReport},
		)
	case nativePostgresBridgeFresh:
		preflight, err := effects.prepare(ctx)
		if err != nil {
			return zero, err
		}
		request.Mode, request.Preflight = executionplan.PostgresReplicationBridgePreflight, &preflight
	case nativePostgresBridgeObserve:
		request.Mode = executionplan.PostgresReplicationBridgeGrantLookup
	default:
		return zero, invalidNativePostgresReplicationBridge()
	}
	grant, err := effects.grant(ctx, request)
	if err != nil {
		return zero, err
	}
	if !validNativePostgresBridgeGrant(input, request, grant) {
		return zero, invalidNativePostgresReplicationBridge()
	}
	if input.Phase == nativePostgresBridgeFresh && grant.Replay {
		return reopenNativePostgresBridgeReceipt(ctx, input, request, effects)
	}
	readback, err := observeNativePostgresBridgeAction(ctx, input, grant, effects)
	if err != nil {
		return readback, err
	}
	return publishNativePostgresBridgeReceipt(ctx, input, request, effects, readback)
}

func validNativePostgresBridgeGrant(
	input nativePostgresBridgeInput,
	request executionplan.PostgresReplicationBridgeRequest,
	grant backingchange.PostgresReplicationPrivateBridgeGrant,
) bool {
	preflight := grant.Preflight
	if preflight.Action != input.Action || preflight.Scope != request.Scope.Bridge ||
		preflight.Source != request.Scope.Source ||
		grant.Revision <= max(request.Scope.VerifyCandidateRevision, preflight.CreateRevision) ||
		request.Preflight != nil && preflight != *request.Preflight ||
		input.Phase == nativePostgresBridgeObserve && !grant.Replay ||
		!grant.Replay && !time.Now().Before(grant.ExpiresAt) {
		return false
	}
	if input.Action == backingchange.PostgresReplicationBridgeCreate {
		return preflight.NetworkID == "" && preflight.CreateRevision == 0
	}
	created := input.Created.Receipt.Created
	return grant.Revision > input.Created.ReceiptRevision && preflight.NetworkID == created.NetworkID &&
		preflight.CreateRevision == created.CreateRevision &&
		preflight.ServingNetworksSHA256 == created.ServingNetworksSHA256 &&
		!preflight.ObservedAt.Before(input.Created.RecordedAt)
}

func observeNativePostgresBridgeAction(
	ctx context.Context,
	input nativePostgresBridgeInput,
	grant backingchange.PostgresReplicationPrivateBridgeGrant,
	effects nativePostgresBridgeEffects,
) (nativePostgresBridgeReadback, error) {
	var result nativePostgresBridgeReadback
	if input.Action == backingchange.PostgresReplicationBridgeCreate {
		id := input.RetainedNetworkID
		if !grant.Replay {
			var err error
			id, err = effects.create(ctx, grant)
			if err != nil {
				result.RetainedNetworkID = id
				return result, err
			}
		}
		result.RetainedNetworkID = id
		created, err := effects.observeCreated(ctx, grant, id)
		if err != nil {
			return result, err
		}
		if created.NetworkID != id || created.Validate(grant) != nil {
			return result, invalidNativePostgresReplicationBridge()
		}
		result.Report.Created = &created
		return result, nil
	}
	var dispatchErr error
	if !grant.Replay {
		var attempted bool
		attempted, dispatchErr = effects.attach(ctx, grant)
		if !attempted {
			if dispatchErr != nil {
				return result, dispatchErr
			}
			return result, invalidNativePostgresReplicationBridge()
		}
	}
	attached, err := effects.observeAttached(ctx, grant)
	if err != nil {
		return result, errs.WrapJoined(errs.KindRequestFailed, dispatchErr, err)
	}
	if attached.Validate(grant, *input.Created.Receipt.Created) != nil {
		return result, invalidNativePostgresReplicationBridge()
	}
	result.Report.Attached = &attached
	return result, nil
}

func reopenNativePostgresBridgeReceipt(
	ctx context.Context,
	input nativePostgresBridgeInput,
	request executionplan.PostgresReplicationBridgeRequest,
	effects nativePostgresBridgeEffects,
) (nativePostgresBridgeReadback, error) {
	request.Mode, request.Preflight = executionplan.PostgresReplicationBridgeReceiptLookup, nil
	ack, err := effects.receipt(ctx, request)
	if err != nil {
		return nativePostgresBridgeReadback{}, err
	}
	if !matchesNativePostgresBridgeReceipt(input, ack.Receipt) {
		return nativePostgresBridgeReadback{}, invalidNativePostgresReplicationBridge()
	}
	return nativePostgresBridgeReadback{Acknowledgment: ack}, nil
}

func publishNativePostgresBridgeReceipt(
	ctx context.Context,
	input nativePostgresBridgeInput,
	request executionplan.PostgresReplicationBridgeRequest,
	effects nativePostgresBridgeEffects,
	result nativePostgresBridgeReadback,
) (nativePostgresBridgeReadback, error) {
	request.Mode, request.Preflight, request.Receipt = executionplan.PostgresReplicationBridgeReport, nil, result.Report
	ack, err := effects.receipt(ctx, request)
	if err != nil {
		return result, err
	}
	if !matchesNativePostgresBridgeReceipt(input, ack.Receipt) {
		return result, invalidNativePostgresReplicationBridge()
	}
	result.Acknowledgment = ack
	return result, nil
}
