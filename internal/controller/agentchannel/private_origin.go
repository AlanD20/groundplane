package agentchannel

import (
	"context"

	"github.com/AlanD20/groundplane/internal/infra/etcd/agentregistration"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

type PrivateOriginReporter interface {
	ReportPrivateOrigin(context.Context, agentregistration.WorkAuthorization,
		*agentpb.PrivateOriginResultRequest,
	) (*agentpb.PrivateOriginResultAck, error)
}

func (server *Server) ConfigurePrivateOrigin(owner PrivateOriginReporter) error {
	if server == nil || owner == nil || server.privateOrigin != nil {
		return errs.New(errs.KindInternal, "private origin reporting is missing or already configured")
	}
	server.privateOrigin = owner
	return nil
}

func (server *Server) reportPrivateOrigin(ctx context.Context, authorization agentregistration.WorkAuthorization,
	request *agentpb.PrivateOriginResultRequest,
) (*agentpb.ControllerMessage, error) {
	if server.privateOrigin == nil {
		return nil, errs.New(errs.KindStateConflict, "private origin reporting is unavailable")
	}
	ack, err := server.privateOrigin.ReportPrivateOrigin(ctx, authorization, request)
	if err != nil {
		return nil, err
	}
	return &agentpb.ControllerMessage{Payload: &agentpb.ControllerMessage_PrivateOriginResultAck{
		PrivateOriginResultAck: ack,
	}}, nil
}
