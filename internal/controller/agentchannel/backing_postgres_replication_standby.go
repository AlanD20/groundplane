package agentchannel

import (
	"context"

	"github.com/AlanD20/groundplane/internal/infra/etcd/agentregistration"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type postgresReplicationStandbyOwner interface {
	PostgresReplicationStandby(
		context.Context,
		agentregistration.WorkAuthorization,
		*agentpb.BackingChangePostgresReplicationStandbyRequest,
	) (*agentpb.BackingChangePostgresReplicationStandbyReply, error)
}

type postgresReplicationStandbyObservationOwner interface {
	PostgresReplicationStandbyObservation(
		context.Context,
		agentregistration.WorkAuthorization,
		*agentpb.BackingChangePostgresReplicationStandbyObservationRequest,
	) (*agentpb.BackingChangePostgresReplicationStandbyObservationReply, error)
}

func (server *Server) postgresReplicationStandbyCheckpoint(
	session *Session,
	generation uint64,
	message *agentpb.AgentMessage,
) (
	bool, *agentpb.ControllerMessage, error,
) {
	request := message.GetBackingChangePostgresReplicationStandbyRequest()
	if request == nil {
		return false, nil, nil
	}
	owner, enabled := server.backingChangeGrants.(postgresReplicationStandbyOwner)
	if !enabled || server.maintenance {
		return true, nil, status.Error(
			codes.FailedPrecondition,
			"PostgreSQL replication standby checkpoints are unavailable",
		)
	}
	authorization, err := server.authenticatedWorkIdentity(session.ctx, session, generation)
	if err != nil {
		return true, nil, taskStoreStatus(err)
	}
	reply, err := owner.PostgresReplicationStandby(session.ctx, authorization, request)
	if err != nil {
		return true, nil, taskStoreStatus(err)
	}
	if reply == nil {
		return true, nil, status.Error(codes.Internal, "PostgreSQL replication standby omitted its acknowledgment")
	}
	return true, &agentpb.ControllerMessage{
		Payload: &agentpb.ControllerMessage_BackingChangePostgresReplicationStandbyReply{
			BackingChangePostgresReplicationStandbyReply: reply,
		},
	}, nil
}

func (server *Server) postgresReplicationStandbyObservationCheckpoint(
	session *Session,
	generation uint64,
	message *agentpb.AgentMessage,
) (
	bool, *agentpb.ControllerMessage, error,
) {
	request := message.GetBackingChangePostgresReplicationStandbyObservationRequest()
	if request == nil {
		return false, nil, nil
	}
	owner, enabled := server.backingChangeGrants.(postgresReplicationStandbyObservationOwner)
	if !enabled || server.maintenance {
		return true, nil, status.Error(
			codes.FailedPrecondition,
			"PostgreSQL replication standby observation is unavailable",
		)
	}
	authorization, err := server.authenticatedWorkIdentity(session.ctx, session, generation)
	if err != nil {
		return true, nil, taskStoreStatus(err)
	}
	reply, err := owner.PostgresReplicationStandbyObservation(session.ctx, authorization, request)
	if err != nil {
		return true, nil, taskStoreStatus(err)
	}
	if reply == nil {
		return true, nil, status.Error(
			codes.Internal,
			"PostgreSQL replication standby observation omitted its acknowledgment",
		)
	}
	return true, &agentpb.ControllerMessage{
		Payload: &agentpb.ControllerMessage_BackingChangePostgresReplicationStandbyObservationReply{
			BackingChangePostgresReplicationStandbyObservationReply: reply,
		},
	}, nil
}
