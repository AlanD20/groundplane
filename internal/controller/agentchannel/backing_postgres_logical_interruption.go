package agentchannel

import (
	"context"

	"github.com/AlanD20/groundplane/internal/infra/etcd/agentregistration"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type interruptedPostgresLogicalCandidateOwner interface {
	GrantInterruptedLogicalCleanup(
		context.Context,
		agentregistration.WorkAuthorization,
		*agentpb.BackingChangePostgresLogicalCleanupRequest,
	) (
		*agentpb.BackingChangePostgresLogicalCleanupGrant, error)
	ReportInterruptedLogicalCandidate(
		context.Context,
		agentregistration.WorkAuthorization,
		*agentpb.BackingChangePostgresLogicalInterruptionReport,
	) (
		*agentpb.BackingChangePostgresLogicalInterruptionAck, error)
}

func (server *Server) interruptedPostgresLogicalCandidateReport(
	session *Session,
	generation uint64,
	message *agentpb.AgentMessage,
) (bool, *agentpb.ControllerMessage, error) {
	report := message.GetBackingChangePostgresLogicalInterruptionReport()
	request := message.GetBackingChangePostgresLogicalCleanupRequest()
	if report == nil && request == nil {
		return false, nil, nil
	}
	if server.backingChangeGrants == nil || server.maintenance {
		return true, nil, status.Error(
			codes.FailedPrecondition,
			"interrupted logical PostgreSQL observations are unavailable",
		)
	}
	authorization, err := server.authenticatedWorkIdentity(session.ctx, session, generation)
	if err != nil {
		return true, nil, taskStoreStatus(err)
	}
	if request != nil {
		grant, err := server.backingChangeGrants.GrantInterruptedLogicalCleanup(session.ctx, authorization, request)
		if err != nil {
			return true, nil, taskStoreStatus(err)
		}
		return true, &agentpb.ControllerMessage{
			Payload: &agentpb.ControllerMessage_BackingChangePostgresLogicalCleanupGrant{
				BackingChangePostgresLogicalCleanupGrant: grant,
			},
		}, nil
	}
	ack, err := server.backingChangeGrants.ReportInterruptedLogicalCandidate(session.ctx, authorization, report)
	if err != nil {
		return true, nil, taskStoreStatus(err)
	}
	return true, &agentpb.ControllerMessage{
		Payload: &agentpb.ControllerMessage_BackingChangePostgresLogicalInterruptionAck{
			BackingChangePostgresLogicalInterruptionAck: ack,
		},
	}, nil
}
