package agentchannel

import (
	"context"

	"github.com/AlanD20/groundplane/internal/infra/etcd/agentregistration"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type postgresReplicationBridgeCheckpointOwner interface {
	PostgresReplicationBridge(
		context.Context,
		agentregistration.WorkAuthorization,
		*agentpb.BackingChangePostgresReplicationBridgeRequest,
	) (*agentpb.BackingChangePostgresReplicationBridgeReply, error)
}

func (server *Server) postgresReplicationBridgeCheckpoint(
	session *Session,
	generation uint64,
	message *agentpb.AgentMessage,
) (
	bool, *agentpb.ControllerMessage, error,
) {
	request := message.GetBackingChangePostgresReplicationBridgeRequest()
	if request == nil {
		return false, nil, nil
	}
	owner, enabled := server.backingChangeGrants.(postgresReplicationBridgeCheckpointOwner)
	if !enabled || server.maintenance {
		return true, nil, status.Error(
			codes.FailedPrecondition,
			"PostgreSQL private replication bridge checkpoints are unavailable",
		)
	}
	authorization, err := server.authenticatedWorkIdentity(session.ctx, session, generation)
	if err != nil {
		return true, nil, taskStoreStatus(err)
	}
	result, err := owner.PostgresReplicationBridge(session.ctx, authorization, request)
	if err != nil {
		return true, nil, taskStoreStatus(err)
	}
	return true, &agentpb.ControllerMessage{
		Payload: &agentpb.ControllerMessage_BackingChangePostgresReplicationBridgeReply{
			BackingChangePostgresReplicationBridgeReply: result,
		},
	}, nil
}
