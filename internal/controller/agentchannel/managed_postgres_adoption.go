package agentchannel

import (
	"context"

	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/agentregistration"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type managedPostgresAdoptionOwner interface {
	ValidateManagedPostgresAdoptionStartRequest(
		context.Context,
		agentregistration.WorkAuthorization,
		workexecution.Attempt,
	) error
	ManagedPostgresAdoptionFence(context.Context, agentregistration.WorkAuthorization,
		*agentpb.ManagedPostgresAdoptionFenceRequest) (*agentpb.ManagedPostgresAdoptionFenceReply, error)
	ManagedPostgresAdoptionRuntime(context.Context, agentregistration.WorkAuthorization,
		*agentpb.ManagedPostgresAdoptionRuntimeRequest) (*agentpb.ManagedPostgresAdoptionRuntimeReply, error)
}

func (server *Server) managedPostgresAdoptionCheckpoint(
	session *Session,
	generation uint64,
	message *agentpb.AgentMessage,
) (bool, *agentpb.ControllerMessage, error) {
	start, fence := message.GetManagedPostgresAdoptionStartRequest(), message.GetManagedPostgresAdoptionFenceRequest()
	runtime := message.GetManagedPostgresAdoptionRuntimeRequest()
	if start == nil && fence == nil && runtime == nil {
		return false, nil, nil
	}
	owner, enabled := server.backingChangeGrants.(managedPostgresAdoptionOwner)
	if !enabled || server.maintenance {
		return true, nil, status.Error(codes.FailedPrecondition, "Managed PostgreSQL adoption is unavailable")
	}
	auth, err := server.authenticatedWorkIdentity(session.ctx, session, generation)
	if err != nil {
		return true, nil, taskStoreStatus(err)
	}
	if start != nil {
		reply, err := server.managedPostgresAdoptionStart(session, owner, auth, start)
		return true, reply, taskStoreStatus(err)
	}
	if runtime != nil {
		ack, err := owner.ManagedPostgresAdoptionRuntime(session.ctx, auth, runtime)
		if err != nil {
			return true, nil, taskStoreStatus(err)
		}
		return true, &agentpb.ControllerMessage{Payload: &agentpb.ControllerMessage_ManagedPostgresAdoptionRuntimeReply{
			ManagedPostgresAdoptionRuntimeReply: ack,
		}}, nil
	}
	ack, err := owner.ManagedPostgresAdoptionFence(session.ctx, auth, fence)
	if err != nil {
		return true, nil, taskStoreStatus(err)
	}
	return true, &agentpb.ControllerMessage{Payload: &agentpb.ControllerMessage_ManagedPostgresAdoptionFenceReply{
		ManagedPostgresAdoptionFenceReply: ack,
	}}, nil
}

func (server *Server) managedPostgresAdoptionStart(session *Session, owner managedPostgresAdoptionOwner,
	auth agentregistration.WorkAuthorization, request *agentpb.ManagedPostgresAdoptionStartRequest,
) (*agentpb.ControllerMessage, error) {
	if server.workStarts == nil {
		return nil, status.Error(codes.FailedPrecondition, "Managed PostgreSQL adoption Start is unavailable")
	}
	attempt, err := executionplan.OpenManagedPostgresAdoptionStart(request, auth.Identity())
	if err != nil {
		return nil, err
	}
	if err := owner.ValidateManagedPostgresAdoptionStartRequest(session.ctx, auth, attempt); err != nil {
		return nil, err
	}
	started, err := server.workStarts.Start(session.ctx, auth, &agentpb.WorkStartRequest{Attempt: request.GetAttempt()})
	if err != nil {
		return nil, err
	}
	ack, err := executionplan.EncodeManagedPostgresAdoptionStartAck(started)
	if err != nil {
		return nil, err
	}
	return &agentpb.ControllerMessage{Payload: &agentpb.ControllerMessage_ManagedPostgresAdoptionStartAck{
		ManagedPostgresAdoptionStartAck: ack,
	}}, nil
}
