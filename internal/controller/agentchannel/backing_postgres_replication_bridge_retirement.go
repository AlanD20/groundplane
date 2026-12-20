package agentchannel

import (
	"context"

	"github.com/AlanD20/groundplane/internal/infra/etcd/agentregistration"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type postgresReplicationBridgeRetirementOwner interface {
	PostgresReplicationBridgeRetirement(
		context.Context,
		agentregistration.WorkAuthorization,
		*agentpb.BackingChangePostgresReplicationBridgeRetirementRequest,
	) (*agentpb.BackingChangePostgresReplicationBridgeRetirementReply, error)
}

func (server *Server) postgresReplicationBridgeRetirement(
	session *Session,
	generation uint64,
	message *agentpb.AgentMessage,
) (bool, *agentpb.ControllerMessage, error) {
	request := message.GetBackingChangePostgresReplicationBridgeRetirementRequest()
	if request == nil {
		return false, nil, nil
	}
	owner, enabled := server.backingChangeGrants.(postgresReplicationBridgeRetirementOwner)
	if !enabled || server.maintenance {
		return true, nil, status.Error(
			codes.FailedPrecondition,
			"PostgreSQL replication bridge retirement is unavailable",
		)
	}
	authorization, err := server.authenticatedWorkIdentity(session.ctx, session, generation)
	if err != nil {
		return true, nil, taskStoreStatus(err)
	}
	reply, err := owner.PostgresReplicationBridgeRetirement(session.ctx, authorization, request)
	if err != nil {
		return true, nil, taskStoreStatus(err)
	}
	return true, &agentpb.ControllerMessage{
		Payload: &agentpb.ControllerMessage_BackingChangePostgresReplicationBridgeRetirementReply{
			BackingChangePostgresReplicationBridgeRetirementReply: reply,
		},
	}, nil
}
