package agentchannel

import (
	"context"

	"github.com/AlanD20/groundplane/internal/infra/etcd/agentregistration"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type postgresReplicationProtectedSetupOwner interface {
	PostgresReplicationProtectedSetup(
		context.Context,
		agentregistration.WorkAuthorization,
		*agentpb.BackingChangePostgresReplicationProtectedSetupRequest,
	) (*agentpb.BackingChangePostgresReplicationProtectedSetupReply, error)
}

func (server *Server) postgresReplicationProtectedSetupCheckpoint(
	session *Session,
	generation uint64,
	message *agentpb.AgentMessage,
) (
	bool, *agentpb.ControllerMessage, error,
) {
	request := message.GetBackingChangePostgresReplicationProtectedSetupRequest()
	if request == nil {
		return false, nil, nil
	}
	owner, enabled := server.backingChangeGrants.(postgresReplicationProtectedSetupOwner)
	if !enabled || server.maintenance {
		return true, nil, status.Error(
			codes.FailedPrecondition,
			"PostgreSQL protected replication setup is unavailable",
		)
	}
	authorization, err := server.authenticatedWorkIdentity(session.ctx, session, generation)
	if err != nil {
		return true, nil, taskStoreStatus(err)
	}
	reply, err := owner.PostgresReplicationProtectedSetup(session.ctx, authorization, request)
	if err != nil {
		return true, nil, taskStoreStatus(err)
	}
	if reply == nil {
		return true, nil, status.Error(
			codes.Internal,
			"PostgreSQL protected replication setup omitted its acknowledgment",
		)
	}
	return true, &agentpb.ControllerMessage{
		Payload: &agentpb.ControllerMessage_BackingChangePostgresReplicationProtectedSetupReply{
			BackingChangePostgresReplicationProtectedSetupReply: reply,
		},
	}, nil
}
