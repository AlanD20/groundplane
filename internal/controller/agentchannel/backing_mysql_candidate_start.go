package agentchannel

import (
	"context"

	"github.com/AlanD20/groundplane/internal/infra/etcd/agentregistration"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type mysqlCandidateStartCheckpointOwner interface {
	MySQLCandidateStart(
		context.Context,
		agentregistration.WorkAuthorization,
		*agentpb.BackingChangeMySQLCandidateStartRequest,
	) (*agentpb.BackingChangeMySQLCandidateStartAck, error)
	MySQLCandidateStarted(
		context.Context,
		agentregistration.WorkAuthorization,
		*agentpb.BackingChangeMySQLCandidateStartedReport,
	) (*agentpb.BackingChangeMySQLCandidateStartedAck, error)
}

func (server *Server) mySQLCandidateStartCheckpoint(
	session *Session,
	generation uint64,
	message *agentpb.AgentMessage,
) (
	bool, *agentpb.ControllerMessage, error,
) {
	request := message.GetBackingChangeMysqlCandidateStart()
	report := message.GetBackingChangeMysqlCandidateStartedReport()
	if request == nil && report == nil {
		return false, nil, nil
	}
	if server.backingChangeGrants == nil || server.maintenance {
		return true, nil, status.Error(codes.FailedPrecondition, "MySQL candidate start checkpoints are unavailable")
	}
	authorization, err := server.authenticatedWorkIdentity(session.ctx, session, generation)
	if err != nil {
		return true, nil, taskStoreStatus(err)
	}
	if report != nil {
		ack, err := server.backingChangeGrants.MySQLCandidateStarted(session.ctx, authorization, report)
		if err != nil {
			return true, nil, taskStoreStatus(err)
		}
		return true, &agentpb.ControllerMessage{
			Payload: &agentpb.ControllerMessage_BackingChangeMysqlCandidateStartedAck{
				BackingChangeMysqlCandidateStartedAck: ack,
			},
		}, nil
	}
	ack, err := server.backingChangeGrants.MySQLCandidateStart(session.ctx, authorization, request)
	if err != nil {
		return true, nil, taskStoreStatus(err)
	}
	return true, &agentpb.ControllerMessage{Payload: &agentpb.ControllerMessage_BackingChangeMysqlCandidateStartAck{
		BackingChangeMysqlCandidateStartAck: ack,
	}}, nil
}
