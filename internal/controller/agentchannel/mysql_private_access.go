package agentchannel

import (
	"context"
	"time"

	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/infra/etcd/agentregistration"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type MySQLPrivateAccessOwner interface {
	MySQLPrivateAccess(
		context.Context,
		agentregistration.WorkAuthorization,
		[16]byte,
		*agentpb.BackingChangeMySQLPrivateAccessRequest,
	) (
		*agentpb.BackingChangeMySQLPrivateAccessAck, error)
	MySQLServingAccess(
		context.Context,
		agentregistration.WorkAuthorization,
		*agentpb.BackingChangeMySQLServingAccessRequest,
	) (
		*agentpb.BackingChangeMySQLServingAccessAck, error)
}

func (server *Server) ConfigureMySQLPrivateAccess(owner MySQLPrivateAccessOwner) error {
	if server == nil || owner == nil || server.mysqlPrivateAccessOwner != nil {
		return status.Error(codes.FailedPrecondition, "MySQL private access configuration is unavailable")
	}
	server.mysqlPrivateAccessOwner = owner
	return nil
}

func (server *Server) mysqlPrivateAccessCheckpoint(session *Session, generation uint64, message *agentpb.AgentMessage,
) (bool, *agentpb.ControllerMessage, error) {
	request := message.GetBackingChangeMysqlPrivateAccessRequest()
	serving := message.GetBackingChangeMysqlServingAccessRequest()
	if request == nil && serving == nil {
		return false, nil, nil
	}
	if server.mysqlPrivateAccessOwner == nil || server.maintenance {
		return true, nil, status.Error(codes.FailedPrecondition, "MySQL private access is unavailable on this channel")
	}
	auth, err := server.authenticatedWorkIdentity(session.ctx, session, generation)
	if err != nil {
		return true, nil, taskStoreStatus(err)
	}
	if serving != nil {
		deadline := serving.GetScope().GetGrant().GetAttempt().GetDeadline().AsTime()
		if recovered := serving.GetScope().GetRecovered(); recovered != nil {
			deadline = time.Unix(0, recovered.GetExpiresAtUnixNano())
			if !time.Now().Before(deadline) {
				return true, nil, status.Error(
					codes.FailedPrecondition,
					"MySQL replacement serving credential grant expired",
				)
			}
		}
		ack, err := server.mysqlPrivateAccessOwner.MySQLServingAccess(session.ctx, auth, serving)
		if err != nil {
			return true, nil, taskStoreStatus(err)
		}
		if serving.GetPassword() != nil && !time.Now().Before(deadline) {
			executionplan.ClearMySQLServingAccessAck(ack)
			return true, nil, status.Error(codes.FailedPrecondition, "MySQL serving credential grant expired")
		}
		return true, &agentpb.ControllerMessage{Payload: &agentpb.ControllerMessage_BackingChangeMysqlServingAccessAck{
			BackingChangeMysqlServingAccessAck: ack,
		}}, nil
	}
	process, err := session.ProcessAuthentication()
	if err != nil {
		return true, nil, taskStoreStatus(err)
	}
	ack, err := server.mysqlPrivateAccessOwner.MySQLPrivateAccess(session.ctx, auth, process.ProcessGeneration, request)
	if err != nil {
		return true, nil, taskStoreStatus(err)
	}
	if request.GetPassword() != nil && !time.Now().Before(request.GetScope().GetAttempt().GetDeadline().AsTime()) {
		executionplan.ClearMySQLPrivateAccessAck(ack)
		return true, nil, status.Error(codes.FailedPrecondition, "MySQL private credential grant expired")
	}
	return true, &agentpb.ControllerMessage{Payload: &agentpb.ControllerMessage_BackingChangeMysqlPrivateAccessAck{
		BackingChangeMysqlPrivateAccessAck: ack,
	}}, nil
}
