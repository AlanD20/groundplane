package agent

import (
	"context"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

func (exchange *nativeExchange) postgresReplicationBridgeGrant(ctx context.Context, attempt workexecution.Attempt,
	request executionplan.PostgresReplicationBridgeRequest,
) (backingchange.PostgresReplicationPrivateBridgeGrant, error) {
	wire, reply, err := exchange.requestPostgresReplicationBridge(ctx, attempt, request)
	if err != nil {
		return backingchange.PostgresReplicationPrivateBridgeGrant{}, err
	}
	return executionplan.OpenPostgresReplicationBridgeGrant(reply, wire)
}

func (exchange *nativeExchange) postgresReplicationBridgeReceipt(ctx context.Context, attempt workexecution.Attempt,
	request executionplan.PostgresReplicationBridgeRequest,
) (executionplan.PostgresReplicationBridgeAcknowledgment, error) {
	wire, reply, err := exchange.requestPostgresReplicationBridge(ctx, attempt, request)
	if err != nil {
		return executionplan.PostgresReplicationBridgeAcknowledgment{}, err
	}
	return executionplan.OpenPostgresReplicationBridgeReceiptAck(reply, wire)
}

func (exchange *nativeExchange) requestPostgresReplicationBridge(
	ctx context.Context,
	attempt workexecution.Attempt,
	request executionplan.PostgresReplicationBridgeRequest,
) (*agentpb.BackingChangePostgresReplicationBridgeRequest, *agentpb.BackingChangePostgresReplicationBridgeReply, error) {
	if exchange == nil || ctx == nil {
		return nil, nil, invalidNativePostgresReplicationBridge()
	}
	wire, err := executionplan.EncodePostgresReplicationBridgeRequest(attempt, request)
	if err != nil {
		return nil, nil, err
	}
	route, err := executionplan.PostgresReplicationBridgeRequestRoute(wire)
	if err != nil {
		return nil, nil, err
	}
	response, err := exchange.request(
		ctx,
		&agentpb.AgentMessage{Payload: &agentpb.AgentMessage_BackingChangePostgresReplicationBridgeRequest{
			BackingChangePostgresReplicationBridgeRequest: wire,
		}},
		wire.GetAttempt(),
		executionplan.PostgresReplicationBridgeExchangeKind,
		route,
	)
	if err != nil {
		return nil, nil, err
	}
	return wire, response.GetBackingChangePostgresReplicationBridgeReply(), nil
}
