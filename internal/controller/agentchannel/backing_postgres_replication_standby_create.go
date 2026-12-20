package agentchannel

import (
	"context"

	"github.com/AlanD20/groundplane/internal/infra/etcd/agentregistration"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type postgresReplicationStandbyCreateOwner interface {
	PostgresReplicationStandbyCreate(
		context.Context,
		agentregistration.WorkAuthorization,
		*agentpb.BackingChangePostgresReplicationStandbyCreateRequest,
	) (*agentpb.BackingChangePostgresReplicationStandbyCreateReply, error)
}

func (server *Server) postgresReplicationStandbyCreateCheckpoint(
	session *Session,
	generation uint64,
	message *agentpb.AgentMessage,
) (
	bool, *agentpb.ControllerMessage, error,
) {
	request := message.GetBackingChangePostgresReplicationStandbyCreateRequest()
	if request == nil {
		return false, nil, nil
	}
	owner, enabled := server.backingChangeGrants.(postgresReplicationStandbyCreateOwner)
	if !enabled || server.maintenance {
		return true, nil, status.Error(codes.FailedPrecondition, "PostgreSQL replication standby Create is unavailable")
	}
	authorization, err := server.authenticatedWorkIdentity(session.ctx, session, generation)
	if err != nil {
		return true, nil, taskStoreStatus(err)
	}
	reply, err := owner.PostgresReplicationStandbyCreate(session.ctx, authorization, request)
	if err != nil {
		return true, nil, taskStoreStatus(err)
	}
	if reply == nil {
		return true, nil, status.Error(
			codes.Internal,
			"PostgreSQL replication standby Create omitted its acknowledgment",
		)
	}
	return true, &agentpb.ControllerMessage{
		Payload: &agentpb.ControllerMessage_BackingChangePostgresReplicationStandbyCreateReply{
			BackingChangePostgresReplicationStandbyCreateReply: reply,
		},
	}, nil
}
