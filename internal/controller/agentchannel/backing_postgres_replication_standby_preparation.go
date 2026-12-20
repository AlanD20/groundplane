package agentchannel

import (
	"context"

	"github.com/AlanD20/groundplane/internal/infra/etcd/agentregistration"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type postgresReplicationStandbyPreparationOwner interface {
	PostgresReplicationStandbyPreparation(
		context.Context,
		agentregistration.WorkAuthorization,
		*agentpb.BackingChangePostgresReplicationStandbyPreparationRequest,
	) (*agentpb.BackingChangePostgresReplicationStandbyPreparationDelivery, error)
}

func (server *Server) postgresReplicationStandbyPreparationCheckpoint(
	session *Session,
	generation uint64,
	message *agentpb.AgentMessage,
) (
	bool, *agentpb.ControllerMessage, error,
) {
	request := message.GetBackingChangePostgresReplicationStandbyPreparationRequest()
	if request == nil {
		return false, nil, nil
	}
	owner, enabled := server.backingChangeGrants.(postgresReplicationStandbyPreparationOwner)
	if !enabled || server.maintenance {
		return true, nil, status.Error(
			codes.FailedPrecondition,
			"PostgreSQL replication standby preparation is unavailable",
		)
	}
	authorization, err := server.authenticatedWorkIdentity(session.ctx, session, generation)
	if err != nil {
		return true, nil, taskStoreStatus(err)
	}
	delivery, err := owner.PostgresReplicationStandbyPreparation(session.ctx, authorization, request)
	if err != nil {
		return true, nil, taskStoreStatus(err)
	}
	if delivery == nil {
		return true, nil, status.Error(
			codes.Internal,
			"PostgreSQL replication standby preparation omitted its delivery",
		)
	}
	return true, &agentpb.ControllerMessage{
		Payload: &agentpb.ControllerMessage_BackingChangePostgresReplicationStandbyPreparationDelivery{
			BackingChangePostgresReplicationStandbyPreparationDelivery: delivery,
		},
	}, nil
}
