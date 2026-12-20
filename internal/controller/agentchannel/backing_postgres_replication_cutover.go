package agentchannel

import (
	"context"

	"github.com/AlanD20/groundplane/internal/infra/etcd/agentregistration"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type postgresReplicationCutoverOwner interface {
	PostgresReplicationCutover(
		context.Context,
		agentregistration.WorkAuthorization,
		*agentpb.BackingChangePostgresReplicationCutoverRequest,
	) (
		*agentpb.BackingChangePostgresReplicationCutoverReply, error,
	)
}

func (server *Server) postgresReplicationCutoverCheckpoint(
	session *Session,
	generation uint64,
	message *agentpb.AgentMessage,
) (
	bool, *agentpb.ControllerMessage, error,
) {
	request := message.GetBackingChangePostgresReplicationCutoverRequest()
	if request == nil {
		return false, nil, nil
	}
	owner, enabled := server.backingChangeGrants.(postgresReplicationCutoverOwner)
	if !enabled || server.maintenance {
		return true, nil, status.Error(codes.FailedPrecondition, "PostgreSQL replication cutover is unavailable")
	}
	authorization, err := server.authenticatedWorkIdentity(session.ctx, session, generation)
	if err != nil {
		return true, nil, taskStoreStatus(err)
	}
	reply, err := owner.PostgresReplicationCutover(session.ctx, authorization, request)
	if err != nil {
		return true, nil, taskStoreStatus(err)
	}
	if reply == nil {
		return true, nil, status.Error(codes.Internal, "PostgreSQL replication cutover omitted its acknowledgment")
	}
	return true, &agentpb.ControllerMessage{
		Payload: &agentpb.ControllerMessage_BackingChangePostgresReplicationCutoverReply{
			BackingChangePostgresReplicationCutoverReply: reply,
		},
	}, nil
}
