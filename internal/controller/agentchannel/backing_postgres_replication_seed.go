package agentchannel

import (
	"context"

	"github.com/AlanD20/groundplane/internal/infra/etcd/agentregistration"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type postgresReplicationSeedOwner interface {
	PostgresReplicationSeed(
		context.Context,
		agentregistration.WorkAuthorization,
		*agentpb.BackingChangePostgresReplicationSeedReport,
	) (*agentpb.BackingChangePostgresReplicationSeedAck, error)
}

type postgresReplicationPreparationOwner interface {
	PostgresReplicationPreparation(
		context.Context,
		agentregistration.WorkAuthorization,
		*agentpb.BackingChangePostgresReplicationPreparationRequest,
	) (*agentpb.BackingChangePostgresReplicationPreparationReply, error)
}

func (server *Server) postgresReplicationPreparationCheckpoint(
	session *Session,
	generation uint64,
	message *agentpb.AgentMessage,
) (
	bool, *agentpb.ControllerMessage, error,
) {
	request := message.GetBackingChangePostgresReplicationPreparationRequest()
	if request == nil {
		return false, nil, nil
	}
	owner, enabled := server.backingChangeGrants.(postgresReplicationPreparationOwner)
	if !enabled || server.maintenance {
		return true, nil, status.Error(codes.FailedPrecondition, "PostgreSQL replication preparation is unavailable")
	}
	authorization, err := server.authenticatedWorkIdentity(session.ctx, session, generation)
	if err != nil {
		return true, nil, taskStoreStatus(err)
	}
	reply, err := owner.PostgresReplicationPreparation(session.ctx, authorization, request)
	if err != nil {
		return true, nil, taskStoreStatus(err)
	}
	return true, &agentpb.ControllerMessage{
		Payload: &agentpb.ControllerMessage_BackingChangePostgresReplicationPreparationReply{
			BackingChangePostgresReplicationPreparationReply: reply,
		},
	}, nil
}

func (server *Server) postgresReplicationSeedCheckpoint(
	session *Session,
	generation uint64,
	message *agentpb.AgentMessage,
) (
	bool, *agentpb.ControllerMessage, error,
) {
	report := message.GetBackingChangePostgresReplicationSeedReport()
	if report == nil {
		return false, nil, nil
	}
	owner, enabled := server.backingChangeGrants.(postgresReplicationSeedOwner)
	if !enabled || server.maintenance {
		return true, nil, status.Error(
			codes.FailedPrecondition,
			"PostgreSQL replication seed checkpoints are unavailable",
		)
	}
	authorization, err := server.authenticatedWorkIdentity(session.ctx, session, generation)
	if err != nil {
		return true, nil, taskStoreStatus(err)
	}
	ack, err := owner.PostgresReplicationSeed(session.ctx, authorization, report)
	if err != nil {
		return true, nil, taskStoreStatus(err)
	}
	return true, &agentpb.ControllerMessage{Payload: &agentpb.ControllerMessage_BackingChangePostgresReplicationSeedAck{
		BackingChangePostgresReplicationSeedAck: ack,
	}}, nil
}
