package handlers

import (
	"context"
	"net/http"

	apiTypes "github.com/AlanD20/groundplane/pkg/api"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/danielgtaylor/huma/v2"
)

type RemoteAgentSetup interface {
	Status(context.Context) (apiTypes.RemoteAgentSetupStatus, error)
	Enable(context.Context, apiTypes.RemoteAgentSetupRequest, string) (apiTypes.RemoteAgentSetupStatus, error)
}

type remoteAgentSetupInput struct {
	RemoteHostWrite
	Body apiTypes.RemoteAgentSetupRequest
}

type remoteAgentSetupOutput struct {
	Body apiTypes.RemoteAgentSetupStatus
}

func (s *Server) registerRemoteAgentSetup() {
	const path = "/controller/remote-agent-setup"
	huma.Register(s.API, huma.Operation{
		OperationID: "controller.remote-agent-setup.show", Method: http.MethodGet, Path: path,
		Summary: "Show Remote Agent setup status", Tags: []string{"Controller"},
		Errors: []int{http.StatusServiceUnavailable},
	}, s.showRemoteAgentSetup)
	huma.Register(s.API, huma.Operation{
		OperationID: "controller.remote-agent-setup.enable", Method: http.MethodPost, Path: path,
		Summary: "Enable private Remote Agent registration", Tags: []string{"Controller"},
		DefaultStatus: http.StatusAccepted,
		Errors:        []int{http.StatusConflict, http.StatusServiceUnavailable},
	}, s.enableRemoteAgentSetup)
	s.setRoutePolicy("POST /api/v1"+path, routePolicy{body: jsonBody})
}

func (s *Server) showRemoteAgentSetup(ctx context.Context, _ *struct{}) (*remoteAgentSetupOutput, error) {
	if s.remoteAgentSetup == nil {
		return nil, errs.New(errs.KindRequestUnavailable, "Remote Agent setup is unavailable")
	}
	status, err := s.remoteAgentSetup.Status(ctx)
	if err != nil {
		return nil, normalizeProjectError(err)
	}
	return &remoteAgentSetupOutput{Body: status}, nil
}

func (s *Server) enableRemoteAgentSetup(
	ctx context.Context,
	request *remoteAgentSetupInput,
) (*remoteAgentSetupOutput, error) {
	if s.remoteAgentSetup == nil {
		return nil, errs.New(errs.KindRequestUnavailable, "Remote Agent setup is unavailable")
	}
	status, err := s.remoteAgentSetup.Enable(ctx, request.Body, request.Key)
	if err != nil {
		return nil, normalizeProjectError(err)
	}
	return &remoteAgentSetupOutput{Body: status}, nil
}
