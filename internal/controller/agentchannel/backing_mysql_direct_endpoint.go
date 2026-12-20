package agentchannel

import (
	"context"

	"github.com/AlanD20/groundplane/internal/infra/etcd/agentregistration"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type mysqlDirectEndpointOwner interface {
	MySQLDirectEndpoint(
		context.Context,
		agentregistration.WorkAuthorization,
		*agentpb.BackingChangeMySQLDirectEndpointReport,
	) (*agentpb.BackingChangeMySQLDirectEndpointAck, error)
	MySQLServing(
		context.Context,
		agentregistration.WorkAuthorization,
		*agentpb.BackingChangeMySQLServingReport,
	) (*agentpb.BackingChangeMySQLServingAck, error)
}

func (server *Server) mySQLServingReport(session *Session, generation uint64, message *agentpb.AgentMessage) (
	bool, *agentpb.ControllerMessage, error,
) {
	report := message.GetBackingChangeMysqlServingReport()
	if report == nil {
		return false, nil, nil
	}
	if server.backingChangeGrants == nil || server.maintenance {
		return true, nil, status.Error(codes.FailedPrecondition, "MySQL serving checkpoint is unavailable")
	}
	authorization, err := server.authenticatedWorkIdentity(session.ctx, session, generation)
	if err != nil {
		return true, nil, taskStoreStatus(err)
	}
	ack, err := server.backingChangeGrants.MySQLServing(session.ctx, authorization, report)
	if err != nil {
		return true, nil, taskStoreStatus(err)
	}
	return true, &agentpb.ControllerMessage{Payload: &agentpb.ControllerMessage_BackingChangeMysqlServingAck{
		BackingChangeMysqlServingAck: ack,
	}}, nil
}

func (server *Server) mySQLDirectEndpointReport(session *Session, generation uint64, message *agentpb.AgentMessage) (
	bool, *agentpb.ControllerMessage, error,
) {
	report := message.GetBackingChangeMysqlDirectEndpointReport()
	if report == nil {
		return false, nil, nil
	}
	if server.backingChangeGrants == nil || server.maintenance {
		return true, nil, status.Error(codes.FailedPrecondition, "MySQL Direct endpoint checkpoint is unavailable")
	}
	authorization, err := server.authenticatedWorkIdentity(session.ctx, session, generation)
	if err != nil {
		return true, nil, taskStoreStatus(err)
	}
	ack, err := server.backingChangeGrants.MySQLDirectEndpoint(session.ctx, authorization, report)
	if err != nil {
		return true, nil, taskStoreStatus(err)
	}
	return true, &agentpb.ControllerMessage{Payload: &agentpb.ControllerMessage_BackingChangeMysqlDirectEndpointAck{
		BackingChangeMysqlDirectEndpointAck: ack,
	}}, nil
}
