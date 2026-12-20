package agentchannel

import (
	"context"

	"github.com/AlanD20/groundplane/internal/infra/etcd/agentregistration"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type interruptedMySQLServingOwner interface {
	ReportInterruptedMySQLServing(
		context.Context,
		agentregistration.WorkAuthorization,
		*agentpb.BackingChangeMySQLServingReadbackReport,
	) (*agentpb.BackingChangeMySQLServingReadbackAck, error)
}

func (server *Server) interruptedMySQLServingReport(
	session *Session,
	generation uint64,
	message *agentpb.AgentMessage,
) (
	bool, *agentpb.ControllerMessage, error,
) {
	payload, ok := message.GetPayload().(*agentpb.AgentMessage_BackingChangeMysqlServingReadbackReport)
	if !ok {
		return false, nil, nil
	}
	if server.backingChangeGrants == nil || server.maintenance {
		return true, nil, status.Error(
			codes.FailedPrecondition,
			"interrupted MySQL serving verification is unavailable",
		)
	}
	authorization, err := server.authenticatedWorkIdentity(session.ctx, session, generation)
	if err != nil {
		return true, nil, taskStoreStatus(err)
	}
	report := payload.BackingChangeMysqlServingReadbackReport
	ack, err := server.backingChangeGrants.ReportInterruptedMySQLServing(session.ctx, authorization, report)
	if err != nil {
		return true, nil, taskStoreStatus(err)
	}
	if ack == nil {
		return true, nil, status.Error(
			codes.Internal,
			"interrupted MySQL serving verification omitted its acknowledgment",
		)
	}
	return true, &agentpb.ControllerMessage{Payload: &agentpb.ControllerMessage_BackingChangeMysqlServingReadbackAck{
		BackingChangeMysqlServingReadbackAck: ack,
	}}, nil
}
