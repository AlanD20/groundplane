package agent

import (
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

func postgresReplicationResponseRoute(
	message *agentpb.ControllerMessage,
) (*agentpb.WorkAttemptIdentity, string, string, bool, error) {
	switch {
	case message.GetBackingChangePostgresReplicationBridgeRetirementReply() != nil:
		request := message.GetBackingChangePostgresReplicationBridgeRetirementReply().GetAccepted()
		route, err := executionplan.PostgresReplicationBridgeRetirementRoute(request)
		return request.GetScope().
				GetForward(),
			executionplan.PostgresReplicationBridgeRetirementExchangeKind, route, true, err
	case message.GetBackingChangePostgresReplicationPreparationReply() != nil:
		reply := message.GetBackingChangePostgresReplicationPreparationReply()
		route, err := executionplan.PostgresReplicationPreparationReplyRoute(reply)
		return reply.GetRequest().
				GetAttempt(),
			executionplan.PostgresReplicationPreparationExchangeKind, route, true, err
	case message.GetBackingChangePostgresReplicationSeedAck() != nil:
		ack := message.GetBackingChangePostgresReplicationSeedAck()
		route, err := executionplan.PostgresReplicationSeedAckRoute(ack)
		return ack.GetAttempt(), executionplan.PostgresReplicationSeedExchangeKind, route, true, err
	case message.GetBackingChangePostgresReplicationBridgeReply() != nil:
		reply := message.GetBackingChangePostgresReplicationBridgeReply()
		route, err := executionplan.PostgresReplicationBridgeReplyRoute(reply)
		return reply.GetAttempt(), executionplan.PostgresReplicationBridgeExchangeKind, route, true, err
	case message.GetBackingChangePostgresReplicationStandbyReply() != nil:
		request := message.GetBackingChangePostgresReplicationStandbyReply().GetAccepted()
		route, err := executionplan.PostgresReplicationStandbyRequestRoute(request)
		return request.GetAttempt(), executionplan.PostgresReplicationStandbyExchangeKind, route, true, err
	case message.GetBackingChangePostgresReplicationStandbyObservationReply() != nil:
		request := message.GetBackingChangePostgresReplicationStandbyObservationReply().GetAccepted()
		route, err := executionplan.PostgresReplicationStandbyObservationRequestRoute(request)
		return request.GetAttempt(), executionplan.PostgresReplicationStandbyObservationExchangeKind, route, true, err
	case message.GetBackingChangePostgresReplicationProtectedSetupReply() != nil:
		request := message.GetBackingChangePostgresReplicationProtectedSetupReply().GetAccepted()
		route, err := executionplan.PostgresReplicationProtectedSetupRequestRoute(request)
		return request.GetAttempt(), executionplan.PostgresReplicationProtectedSetupExchangeKind, route, true, err
	case message.GetBackingChangePostgresReplicationStandbyCreateReply() != nil:
		request := message.GetBackingChangePostgresReplicationStandbyCreateReply().GetAccepted()
		route, err := executionplan.PostgresReplicationStandbyCreateRequestRoute(request)
		return request.GetAttempt(), executionplan.PostgresReplicationStandbyCreateExchangeKind, route, true, err
	case message.GetBackingChangePostgresReplicationStandbyPreparationDelivery() != nil:
		request := message.GetBackingChangePostgresReplicationStandbyPreparationDelivery().GetAccepted()
		route, err := executionplan.PostgresReplicationStandbyPreparationRequestRoute(request)
		return request.GetAttempt(), executionplan.PostgresReplicationStandbyPreparationExchangeKind, route, true, err
	case message.GetBackingChangePostgresReplicationCutoverReply() != nil:
		request := message.GetBackingChangePostgresReplicationCutoverReply().GetAccepted()
		route, err := executionplan.PostgresReplicationCutoverRequestRoute(request)
		return request.GetAttempt(), executionplan.PostgresReplicationCutoverExchangeKind, route, true, err
	default:
		return nil, "", "", false, nil
	}
}
