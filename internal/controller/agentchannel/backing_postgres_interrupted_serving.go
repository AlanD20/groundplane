package agentchannel

import (
	"context"

	"github.com/AlanD20/groundplane/internal/infra/etcd/agentregistration"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type interruptedPostgresServingOwner interface {
	ReportInterruptedServing(
		context.Context,
		agentregistration.WorkAuthorization,
		*agentpb.BackingChangePostgresInterruptedServingReport,
	) (*agentpb.BackingChangePostgresInterruptedServingAck, error)
}

func (server *Server) interruptedPostgresServingReport(
	session *Session,
	generation uint64,
	message *agentpb.AgentMessage,
) (
	bool, *agentpb.ControllerMessage, error,
) {
	report := message.GetBackingChangePostgresInterruptedServingReport()
	if report == nil {
		return false, nil, nil
	}
	if server.backingChangeGrants == nil || server.maintenance {
		return true, nil, status.Error(
			codes.FailedPrecondition,
			"interrupted PostgreSQL serving verification is unavailable",
		)
	}
	authorization, err := server.authenticatedWorkIdentity(session.ctx, session, generation)
	if err != nil {
		return true, nil, taskStoreStatus(err)
	}
	ack, err := server.backingChangeGrants.ReportInterruptedServing(session.ctx, authorization, report)
	if err != nil {
		return true, nil, taskStoreStatus(err)
	}
	return true, &agentpb.ControllerMessage{
		Payload: &agentpb.ControllerMessage_BackingChangePostgresInterruptedServingAck{
			BackingChangePostgresInterruptedServingAck: ack,
		},
	}, nil
}
