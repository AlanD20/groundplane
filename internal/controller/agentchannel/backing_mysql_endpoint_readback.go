package agentchannel

import (
	"context"

	"github.com/AlanD20/groundplane/internal/infra/etcd/agentregistration"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type interruptedMySQLEndpointOwner interface {
	ReportInterruptedMySQLEndpoint(
		context.Context,
		agentregistration.WorkAuthorization,
		*agentpb.BackingChangeMySQLEndpointReadbackReport,
	) (*agentpb.BackingChangeMySQLEndpointReadbackAck, error)
}

func (server *Server) interruptedMySQLEndpointReport(
	session *Session,
	generation uint64,
	message *agentpb.AgentMessage,
) (
	bool, *agentpb.ControllerMessage, error,
) {
	payload, ok := message.GetPayload().(*agentpb.AgentMessage_BackingChangeMysqlEndpointReadbackReport)
	if !ok {
		return false, nil, nil
	}
	owner := server.backingChangeGrants
	if owner == nil || server.maintenance {
		return true, nil, status.Error(
			codes.FailedPrecondition,
			"interrupted MySQL endpoint verification is unavailable",
		)
	}
	authorization, err := server.authenticatedWorkIdentity(session.ctx, session, generation)
	if err != nil {
		return true, nil, taskStoreStatus(err)
	}
	ack, err := owner.ReportInterruptedMySQLEndpoint(
		session.ctx,
		authorization,
		payload.BackingChangeMysqlEndpointReadbackReport,
	)
	if err != nil {
		return true, nil, taskStoreStatus(err)
	}
	if ack == nil {
		return true, nil, status.Error(
			codes.Internal,
			"interrupted MySQL endpoint verification omitted its acknowledgment",
		)
	}
	return true, &agentpb.ControllerMessage{Payload: &agentpb.ControllerMessage_BackingChangeMysqlEndpointReadbackAck{
		BackingChangeMysqlEndpointReadbackAck: ack,
	}}, nil
}
