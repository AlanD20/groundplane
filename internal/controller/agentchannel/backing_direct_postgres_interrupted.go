package agentchannel

import (
	"context"

	"github.com/AlanD20/groundplane/internal/infra/etcd/agentregistration"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type interruptedDirectPostgresOwner interface {
	ReportInterruptedDirectPostgres(
		context.Context,
		agentregistration.WorkAuthorization,
		*agentpb.BackingChangeDirectPostgresInterruptedReport,
	) (*agentpb.BackingChangeDirectPostgresInterruptedAck, error)
}

func (server *Server) interruptedDirectPostgresReport(
	session *Session,
	generation uint64,
	message *agentpb.AgentMessage,
) (bool, *agentpb.ControllerMessage, error) {
	report := message.GetBackingChangeDirectPostgresInterruptedReport()
	if report == nil {
		return false, nil, nil
	}
	owner, ok := server.backingChangeGrants.(interruptedDirectPostgresOwner)
	if !ok || server.maintenance {
		return true, nil, status.Error(codes.FailedPrecondition, "Direct PostgreSQL start readback is unavailable")
	}
	authorization, err := server.authenticatedWorkIdentity(session.ctx, session, generation)
	if err != nil {
		return true, nil, taskStoreStatus(err)
	}
	ack, err := owner.ReportInterruptedDirectPostgres(session.ctx, authorization, report)
	if err != nil {
		return true, nil, taskStoreStatus(err)
	}
	return true, &agentpb.ControllerMessage{
		Payload: &agentpb.ControllerMessage_BackingChangeDirectPostgresInterruptedAck{
			BackingChangeDirectPostgresInterruptedAck: ack,
		},
	}, nil
}
