package agentchannel

import (
	"context"
	"time"

	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/infra/etcd/agentregistration"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

func (server *Server) deliverMySQLBootstrap(stream agentpb.AgentChannel_ConnectServer, session *Session,
	generation uint64, request *agentpb.BackingChangeMySQLBootstrapRequest,
) error {
	if _, _, err := executionplan.MySQLBootstrapRoute(request); err != nil {
		return err
	}
	if server.backupWorkSecrets == nil || server.backingChangeGrants == nil || server.maintenance {
		return errs.New(errs.KindStateConflict, "MySQL candidate bootstrap is unavailable on this channel")
	}
	authorization, err := server.authenticatedWorkIdentity(session.ctx, session, generation)
	if err != nil {
		return err
	}
	return server.deliverAuthorizedMySQLBootstrap(session.ctx, stream, authorization, request)
}

func (server *Server) deliverAuthorizedMySQLBootstrap(ctx context.Context, stream agentpb.AgentChannel_ConnectServer,
	authorization agentregistration.WorkAuthorization, request *agentpb.BackingChangeMySQLBootstrapRequest,
) error {
	return server.backupWorkSecrets.UseMySQLCandidateBootstrap(
		ctx,
		authorization,
		request,
		func(password []byte) error {
			if err := ctx.Err(); err != nil {
				return err
			}
			if !time.Now().Before(request.GetScope().GetAttempt().GetDeadline().AsTime()) ||
				!executionplan.ValidMySQLBootstrapPassword(password) {
				return errs.New(errs.KindStateConflict, "MySQL candidate bootstrap delivery is outside its grant")
			}
			// The Controller protector owns and clears password when Send returns.
			// The reply never owns an independent plaintext copy.
			delivery := &agentpb.BackingChangeMySQLBootstrapDelivery{Request: request, Password: password}
			defer func() { delivery.Password = nil }()
			return stream.Send(
				&agentpb.ControllerMessage{Payload: &agentpb.ControllerMessage_BackingChangeMysqlBootstrapDelivery{
					BackingChangeMysqlBootstrapDelivery: delivery,
				}},
			)
		},
	)
}
