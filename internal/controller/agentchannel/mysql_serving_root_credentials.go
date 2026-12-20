package agentchannel

import (
	"time"

	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

func (server *Server) deliverMySQLServingRoot(stream agentpb.AgentChannel_ConnectServer, session *Session,
	generation uint64, request *agentpb.BackingChangeMySQLServingRootRequest,
) error {
	if _, _, err := executionplan.MySQLServingRootRoute(request); err != nil {
		return err
	}
	if server.backupWorkSecrets == nil || server.backingChangeGrants == nil || server.maintenance {
		return errs.New(errs.KindStateConflict, "MySQL serving root is unavailable on this channel")
	}
	authorization, err := server.authenticatedWorkIdentity(session.ctx, session, generation)
	if err != nil {
		return err
	}
	return server.backupWorkSecrets.UseMySQLCandidateServingRoot(
		session.ctx,
		authorization,
		request,
		func(password []byte) error {
			if err := session.ctx.Err(); err != nil {
				return err
			}
			if !time.Now().Before(request.GetScope().GetScope().GetAttempt().GetDeadline().AsTime()) ||
				!executionplan.ValidMySQLServingRootPassword(password) {
				return errs.New(errs.KindStateConflict, "MySQL serving root delivery is outside its grant")
			}
			delivery := &agentpb.BackingChangeMySQLServingRootDelivery{Request: request, Password: password}
			defer func() { delivery.Password = nil }()
			return stream.Send(
				&agentpb.ControllerMessage{Payload: &agentpb.ControllerMessage_BackingChangeMysqlServingRootDelivery{
					BackingChangeMysqlServingRootDelivery: delivery,
				}},
			)
		},
	)
}
