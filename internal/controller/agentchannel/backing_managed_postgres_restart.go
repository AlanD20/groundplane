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

type managedPostgresRestartOwner interface {
	ManagedPostgresRestartRequest(
		context.Context,
		agentregistration.WorkAuthorization,
		*agentpb.BackingChangeManagedPostgresRestartRequest,
	) (*agentpb.BackingChangeManagedPostgresRestartDelivery, error)
	ManagedPostgresRestartAction(
		context.Context,
		agentregistration.WorkAuthorization,
		*agentpb.BackingChangeManagedPostgresRestartActionRequest,
	) (*agentpb.BackingChangeManagedPostgresRestartGrant, error)
	ManagedPostgresRestartReport(
		context.Context,
		agentregistration.WorkAuthorization,
		*agentpb.BackingChangeManagedPostgresRestartReport,
	) (*agentpb.BackingChangeManagedPostgresRestartAck, error)
}

func validateCheckpointIdentity(
	message *agentpb.AgentMessage,
	attempt *agentpb.WorkAttemptIdentity,
	actor workexecution.Identity,
) error {
	switch payload := message.GetPayload().(type) {
	case *agentpb.AgentMessage_BackingChangeMysqlServingAccessRequest:
		request := payload.BackingChangeMysqlServingAccessRequest
		if request.GetScope().GetRecovered() == nil {
			_, err := workexecution.DecodeAgentAttempt(attempt, actor)
			return err
		}
		scope, _, err := executionplan.OpenMySQLVerifyServingReadbackReport(
			&agentpb.BackingChangeMySQLVerifyServingReadbackReport{Observed: request.GetScope()}, actor)
		if err == nil && request.GetEndpointRevision() != scope.EndpointRevision {
			return status.Error(codes.FailedPrecondition, "MySQL serving credential request names another endpoint")
		}
		return err
	case *agentpb.AgentMessage_BackingChangeMysqlFenceReadbackReport:
		_, _, err := executionplan.OpenMySQLFenceReadbackReport(payload.BackingChangeMysqlFenceReadbackReport, actor)
		return err
	case *agentpb.AgentMessage_BackingChangeMysqlStartReadbackReport:
		_, _, err := executionplan.OpenMySQLStartReadbackReport(payload.BackingChangeMysqlStartReadbackReport, actor)
		return err
	case *agentpb.AgentMessage_BackingChangeMysqlEndpointReadbackReport:
		_, _, err := executionplan.OpenMySQLEndpointReadbackReport(payload.BackingChangeMysqlEndpointReadbackReport, actor)
		return err
	case *agentpb.AgentMessage_BackingChangeMysqlVerifyServingReadbackReport:
		_, _, err := executionplan.OpenMySQLVerifyServingReadbackReport(payload.BackingChangeMysqlVerifyServingReadbackReport, actor)
		return err
	case *agentpb.AgentMessage_BackingChangeMysqlServingReadbackReport:
		_, _, err := executionplan.OpenMySQLServingReadbackReport(payload.BackingChangeMysqlServingReadbackReport, actor)
		return err
	case *agentpb.AgentMessage_BackingChangeManagedPostgresStorageRetirementRequest:
		_, _, _, err := executionplan.OpenInterruptedManagedPostgresStorageRetirementRequest(payload.BackingChangeManagedPostgresStorageRetirementRequest, actor)
		return err
	case *agentpb.AgentMessage_BackingChangeManagedPostgresFenceInterruptedReport:
		_, _, err := executionplan.OpenInterruptedManagedPostgresFenceReport(payload.BackingChangeManagedPostgresFenceInterruptedReport, actor)
		return err
	case *agentpb.AgentMessage_BackingChangeManagedPostgresFenceShutdownRequest:
		_, _, err := executionplan.OpenInterruptedManagedPostgresFenceShutdownRequest(payload.BackingChangeManagedPostgresFenceShutdownRequest, actor)
		return err
	case *agentpb.AgentMessage_BackingChangeManagedPostgresRestartRequest:
		_, err := executionplan.OpenManagedPostgresRestartRequest(payload.BackingChangeManagedPostgresRestartRequest, actor)
		return err
	case *agentpb.AgentMessage_BackingChangeManagedPostgresRestartActionRequest:
		_, _, err := executionplan.OpenManagedPostgresRestartActionRequest(payload.BackingChangeManagedPostgresRestartActionRequest, actor)
		return err
	case *agentpb.AgentMessage_BackingChangeManagedPostgresRestartReport:
		_, _, err := executionplan.OpenManagedPostgresRestartReport(payload.BackingChangeManagedPostgresRestartReport, actor)
		return err
	case *agentpb.AgentMessage_BackingChangeManagedPostgresRollbackServingRecoveryReport:
		_, _, err := executionplan.OpenManagedPostgresRollbackServingRecoveryReport(payload.BackingChangeManagedPostgresRollbackServingRecoveryReport, actor)
		return err
	case *agentpb.AgentMessage_BackingChangeManagedPostgresRollbackPolicyTakeoverRequest:
		_, _, _, err := executionplan.OpenManagedPostgresRollbackPolicyTakeoverRequest(payload.BackingChangeManagedPostgresRollbackPolicyTakeoverRequest, actor)
		return err
	case *agentpb.AgentMessage_BackingChangeManagedPostgresRollbackSwitchRecoveryReport:
		_, _, err := executionplan.OpenManagedPostgresRollbackSwitchRecoveryReport(payload.BackingChangeManagedPostgresRollbackSwitchRecoveryReport, actor)
		return err
	case *agentpb.AgentMessage_BackingChangeManagedPostgresRollbackSwitchTakeoverRequest:
		_, _, err := executionplan.OpenManagedPostgresRollbackSwitchTakeoverRequest(payload.BackingChangeManagedPostgresRollbackSwitchTakeoverRequest, actor)
		return err
	case *agentpb.AgentMessage_BackingChangeManagedPostgresRollbackStartedRecoveryReport:
		_, _, err := executionplan.OpenManagedPostgresRollbackStartedRecoveryReport(payload.BackingChangeManagedPostgresRollbackStartedRecoveryReport, actor)
		return err
	case *agentpb.AgentMessage_BackingChangeManagedPostgresRollbackStartTakeoverRequest:
		_, _, err := executionplan.OpenManagedPostgresRollbackStartTakeoverRequest(payload.BackingChangeManagedPostgresRollbackStartTakeoverRequest, actor)
		return err
	case *agentpb.AgentMessage_BackingChangeManagedPostgresRollbackOriginalRecoveryReport:
		_, _, err := executionplan.OpenManagedPostgresRollbackOriginalRecoveryReport(payload.BackingChangeManagedPostgresRollbackOriginalRecoveryReport, actor)
		return err
	case *agentpb.AgentMessage_BackingChangeManagedPostgresRollbackFencedRecoveryReport:
		_, _, err := executionplan.OpenManagedPostgresRollbackFencedRecoveryReport(payload.BackingChangeManagedPostgresRollbackFencedRecoveryReport, actor)
		return err
	case *agentpb.AgentMessage_BackingChangeManagedPostgresRollbackShutdownTakeoverRequest:
		_, _, err := executionplan.OpenManagedPostgresRollbackShutdownTakeoverRequest(payload.BackingChangeManagedPostgresRollbackShutdownTakeoverRequest, actor)
		return err
	default:
		_, err := workexecution.DecodeAgentAttempt(attempt, actor)
		return err
	}
}

func (server *Server) managedPostgresRestartCheckpoint(
	session *Session,
	generation uint64,
	message *agentpb.AgentMessage,
) (bool, *agentpb.ControllerMessage, error) {
	request, action, report := message.GetBackingChangeManagedPostgresRestartRequest(),
		message.GetBackingChangeManagedPostgresRestartActionRequest(), message.GetBackingChangeManagedPostgresRestartReport()
	if request == nil && action == nil && report == nil {
		return false, nil, nil
	}
	owner := server.backingChangeGrants
	if owner == nil || server.maintenance {
		return true, nil, status.Error(codes.FailedPrecondition, "Managed PostgreSQL restart policy is unavailable")
	}
	authorization, err := server.authenticatedWorkIdentity(session.ctx, session, generation)
	if err != nil {
		return true, nil, taskStoreStatus(err)
	}
	reply := &agentpb.ControllerMessage{}
	switch {
	case request != nil:
		delivery, requestErr := owner.ManagedPostgresRestartRequest(session.ctx, authorization, request)
		reply.Payload, err = &agentpb.ControllerMessage_BackingChangeManagedPostgresRestartDelivery{
			BackingChangeManagedPostgresRestartDelivery: delivery,
		}, requestErr
	case action != nil:
		grant, actionErr := owner.ManagedPostgresRestartAction(session.ctx, authorization, action)
		reply.Payload, err = &agentpb.ControllerMessage_BackingChangeManagedPostgresRestartGrant{
			BackingChangeManagedPostgresRestartGrant: grant,
		}, actionErr
	case report != nil:
		ack, reportErr := owner.ManagedPostgresRestartReport(session.ctx, authorization, report)
		reply.Payload, err = &agentpb.ControllerMessage_BackingChangeManagedPostgresRestartAck{
			BackingChangeManagedPostgresRestartAck: ack,
		}, reportErr
	}
	if err != nil {
		return true, nil, taskStoreStatus(err)
	}
	return true, reply, nil
}
