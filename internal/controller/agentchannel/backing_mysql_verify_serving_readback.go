package agentchannel

import (
	"context"

	"github.com/AlanD20/groundplane/internal/infra/etcd/agentregistration"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type interruptedMySQLVerifyServingOwner interface {
	ReportInterruptedMySQLVerifyServing(
		context.Context,
		agentregistration.WorkAuthorization,
		*agentpb.BackingChangeMySQLVerifyServingReadbackReport,
	) (*agentpb.BackingChangeMySQLVerifyServingReadbackAck, error)
}

func (server *Server) interruptedMySQLVerifyServingReport(
	session *Session,
	generation uint64,
	message *agentpb.AgentMessage,
) (
	bool, *agentpb.ControllerMessage, error,
) {
	payload, ok := message.GetPayload().(*agentpb.AgentMessage_BackingChangeMysqlVerifyServingReadbackReport)
	if !ok {
		return false, nil, nil
	}
	owner := server.backingChangeGrants
	if owner == nil || server.maintenance {
		return true, nil, status.Error(
			codes.FailedPrecondition,
			"interrupted MySQL serving verification is unavailable",
		)
	}
	authorization, err := server.authenticatedWorkIdentity(session.ctx, session, generation)
	if err != nil {
		return true, nil, taskStoreStatus(err)
	}
	ack, err := owner.ReportInterruptedMySQLVerifyServing(
		session.ctx,
		authorization,
		payload.BackingChangeMysqlVerifyServingReadbackReport,
	)
	if err != nil {
		return true, nil, taskStoreStatus(err)
	}
	if ack == nil {
		return true, nil, status.Error(
			codes.Internal,
			"interrupted MySQL serving verification omitted its acknowledgment",
		)
	}
	return true, &agentpb.ControllerMessage{
		Payload: &agentpb.ControllerMessage_BackingChangeMysqlVerifyServingReadbackAck{
			BackingChangeMysqlVerifyServingReadbackAck: ack,
		},
	}, nil
}
