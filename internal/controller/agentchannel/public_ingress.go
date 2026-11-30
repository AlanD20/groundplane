package agentchannel

import (
	"context"
	"time"

	"github.com/AlanD20/groundplane/internal/common/ingressexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/agentregistration"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/grpc/metadata"
)

type PublicIngressReporter interface {
	ReportPublicIngress(
		context.Context,
		agentregistration.WorkAuthorization,
		*agentpb.PublicIngressResultRequest,
	) (*agentpb.PublicIngressResultAck, error)
	ObservePublicIngressFailure(
		context.Context,
		agentregistration.WorkAuthorization,
		*agentpb.PublicIngressFailureDiagnostic,
	)
}

func (server *Server) advertisePublicIngressDiagnostics(stream agentpb.AgentChannel_ConnectServer) {
	if server.publicIngress != nil {
		_ = stream.SetHeader(
			metadata.Pairs(ingressexecution.FailureDiagnosticHeader, ingressexecution.FailureDiagnosticVersion),
		)
	}
}

func (server *Server) observePublicIngressFailure(
	session *Session,
	generation uint64,
	diagnostic *agentpb.PublicIngressFailureDiagnostic,
) {
	if server.publicIngress == nil {
		return
	}
	ctx, cancel := context.WithTimeout(session.ctx, 2*time.Second)
	defer cancel()
	authorization, err := server.authenticatedWorkIdentity(ctx, session, generation)
	if err == nil {
		server.publicIngress.ObservePublicIngressFailure(ctx, authorization, diagnostic)
	}
}

func (server *Server) ConfigurePublicIngress(owner PublicIngressReporter) error {
	if server == nil || owner == nil || server.publicIngress != nil {
		return errs.New(errs.KindInternal, "public ingress reporting is missing or already configured")
	}
	server.publicIngress = owner
	return nil
}

func (server *Server) reportPublicIngress(
	ctx context.Context,
	authorization agentregistration.WorkAuthorization,
	request *agentpb.PublicIngressResultRequest,
) (*agentpb.ControllerMessage, error) {
	if server.publicIngress == nil {
		return nil, errs.New(errs.KindStateConflict, "public ingress reporting is unavailable")
	}
	ack, err := server.publicIngress.ReportPublicIngress(ctx, authorization, request)
	if err != nil {
		return nil, err
	}
	return &agentpb.ControllerMessage{Payload: &agentpb.ControllerMessage_PublicIngressResultAck{
		PublicIngressResultAck: ack,
	}}, nil
}
