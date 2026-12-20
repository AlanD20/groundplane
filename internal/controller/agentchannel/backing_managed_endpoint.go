package agentchannel

import (
	"context"

	"github.com/AlanD20/groundplane/internal/infra/etcd/agentregistration"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type managedEndpointCheckpointOwner interface {
	ManagedPostgresDormantDispatch(
		context.Context,
		agentregistration.WorkAuthorization,
		*agentpb.BackingChangeManagedPostgresDormantRequest,
	) (*agentpb.BackingChangeManagedPostgresDormantGrant, error)
	ManagedEndpointDispatch(
		context.Context,
		agentregistration.WorkAuthorization,
		*agentpb.BackingChangeManagedEndpointRequest,
	) (*agentpb.BackingChangeManagedEndpointAdmission, error)
	ManagedEndpointReport(
		context.Context,
		agentregistration.WorkAuthorization,
		*agentpb.BackingChangeManagedEndpointReport,
	) (*agentpb.BackingChangeManagedEndpointAck, error)
	ReportInterruptedManagedEndpoint(
		context.Context,
		agentregistration.WorkAuthorization,
		*agentpb.BackingChangeManagedEndpointInterruptedReport,
	) (*agentpb.BackingChangeManagedEndpointInterruptedAck, error)
	ReportInterruptedManagedPostgresStart(
		context.Context,
		agentregistration.WorkAuthorization,
		*agentpb.BackingChangeManagedPostgresStartInterruptedReport,
	) (*agentpb.BackingChangeManagedPostgresStartInterruptedAck, error)
	ReportInterruptedManagedPostgresFence(
		context.Context,
		agentregistration.WorkAuthorization,
		*agentpb.BackingChangeManagedPostgresFenceInterruptedReport,
	) (*agentpb.BackingChangeManagedPostgresFenceInterruptedAck, error)
	DispatchInterruptedManagedPostgresFenceShutdown(
		context.Context,
		agentregistration.WorkAuthorization,
		*agentpb.BackingChangeManagedPostgresFenceShutdownRequest,
	) (*agentpb.BackingChangeManagedPostgresFenceShutdownAck, error)
	ReportManagedPostgresOriginalRecovery(
		context.Context,
		agentregistration.WorkAuthorization,
		*agentpb.BackingChangeManagedPostgresOriginalRequest,
	) (*agentpb.BackingChangeManagedPostgresOriginalAck, error)
}

func (server *Server) managedEndpointCheckpoint(session *Session, generation uint64, message *agentpb.AgentMessage) (
	bool, *agentpb.ControllerMessage, error,
) {
	switch message.GetPayload().(type) {
	case *agentpb.AgentMessage_BackingChangeManagedEndpointRequest, *agentpb.AgentMessage_BackingChangeManagedEndpointReport,
		*agentpb.AgentMessage_BackingChangeManagedPostgresDormantRequest, *agentpb.AgentMessage_BackingChangeManagedEndpointInterruptedReport,
		*agentpb.AgentMessage_BackingChangeManagedPostgresStartInterruptedReport, *agentpb.AgentMessage_BackingChangeManagedPostgresOriginalRequest,
		*agentpb.AgentMessage_BackingChangeManagedPostgresFenceInterruptedReport, *agentpb.AgentMessage_BackingChangeManagedPostgresFenceShutdownRequest:
	default:
		return false, nil, nil
	}
	if server.backingChangeGrants == nil || server.maintenance {
		return true, nil, status.Error(
			codes.FailedPrecondition,
			"Managed Backing Service endpoint checkpoints are unavailable",
		)
	}
	authorization, err := server.authenticatedWorkIdentity(session.ctx, session, generation)
	if err != nil {
		return true, nil, taskStoreStatus(err)
	}
	owner := server.backingChangeGrants
	reply := &agentpb.ControllerMessage{}
	switch payload := message.GetPayload().(type) {
	case *agentpb.AgentMessage_BackingChangeManagedEndpointRequest:
		admission, dispatchErr := owner.ManagedEndpointDispatch(session.ctx, authorization, payload.BackingChangeManagedEndpointRequest)
		reply.Payload, err = &agentpb.ControllerMessage_BackingChangeManagedEndpointAdmission{BackingChangeManagedEndpointAdmission: admission}, dispatchErr
	case *agentpb.AgentMessage_BackingChangeManagedEndpointReport:
		ack, reportErr := owner.ManagedEndpointReport(session.ctx, authorization, payload.BackingChangeManagedEndpointReport)
		reply.Payload, err = &agentpb.ControllerMessage_BackingChangeManagedEndpointAck{BackingChangeManagedEndpointAck: ack}, reportErr
	case *agentpb.AgentMessage_BackingChangeManagedEndpointInterruptedReport:
		ack, reportErr := owner.ReportInterruptedManagedEndpoint(session.ctx, authorization, payload.BackingChangeManagedEndpointInterruptedReport)
		reply.Payload, err = &agentpb.ControllerMessage_BackingChangeManagedEndpointInterruptedAck{BackingChangeManagedEndpointInterruptedAck: ack}, reportErr
	case *agentpb.AgentMessage_BackingChangeManagedPostgresStartInterruptedReport:
		ack, reportErr := owner.ReportInterruptedManagedPostgresStart(session.ctx, authorization, payload.BackingChangeManagedPostgresStartInterruptedReport)
		reply.Payload, err = &agentpb.ControllerMessage_BackingChangeManagedPostgresStartInterruptedAck{BackingChangeManagedPostgresStartInterruptedAck: ack}, reportErr
	case *agentpb.AgentMessage_BackingChangeManagedPostgresFenceInterruptedReport:
		ack, reportErr := owner.ReportInterruptedManagedPostgresFence(session.ctx, authorization, payload.BackingChangeManagedPostgresFenceInterruptedReport)
		reply.Payload, err = &agentpb.ControllerMessage_BackingChangeManagedPostgresFenceInterruptedAck{BackingChangeManagedPostgresFenceInterruptedAck: ack}, reportErr
	case *agentpb.AgentMessage_BackingChangeManagedPostgresFenceShutdownRequest:
		ack, dispatchErr := owner.DispatchInterruptedManagedPostgresFenceShutdown(session.ctx, authorization, payload.BackingChangeManagedPostgresFenceShutdownRequest)
		reply.Payload, err = &agentpb.ControllerMessage_BackingChangeManagedPostgresFenceShutdownAck{BackingChangeManagedPostgresFenceShutdownAck: ack}, dispatchErr
	case *agentpb.AgentMessage_BackingChangeManagedPostgresOriginalRequest:
		ack, reportErr := owner.ReportManagedPostgresOriginalRecovery(session.ctx, authorization, payload.BackingChangeManagedPostgresOriginalRequest)
		reply.Payload, err = &agentpb.ControllerMessage_BackingChangeManagedPostgresOriginalAck{BackingChangeManagedPostgresOriginalAck: ack}, reportErr
	case *agentpb.AgentMessage_BackingChangeManagedPostgresDormantRequest:
		grant, dispatchErr := owner.ManagedPostgresDormantDispatch(session.ctx, authorization, payload.BackingChangeManagedPostgresDormantRequest)
		reply.Payload, err = &agentpb.ControllerMessage_BackingChangeManagedPostgresDormantGrant{BackingChangeManagedPostgresDormantGrant: grant}, dispatchErr
	}
	if err != nil {
		return true, nil, taskStoreStatus(err)
	}
	return true, reply, nil
}
