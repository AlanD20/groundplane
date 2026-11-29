package handlers

import (
	"context"
	"net/http"
	"slices"

	"github.com/AlanD20/groundplane/internal/controller/releaseoperation"
	idempotencyrecord "github.com/AlanD20/groundplane/internal/infra/etcd/idempotency"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	servicerecord "github.com/AlanD20/groundplane/internal/infra/etcd/services"
	apiTypes "github.com/AlanD20/groundplane/pkg/api"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/danielgtaylor/huma/v2"
)

type ServiceMover interface {
	MoveService(
		context.Context,
		string,
		releaseoperation.ServiceMoveInput,
		string,
	) (idempotencyrecord.IdempotencyResponse, error)
}

type ServiceMoveReviewer interface {
	ReviewServiceMove(
		context.Context,
		keyvalue.Versioned[servicerecord.ServiceRecord],
	) (*apiTypes.ServiceMoveContext, error)
}

type serviceMoveInput struct {
	ID             string `path:"id" pattern:"^svc_[0-9A-HJKMNP-TV-Z]{26}$"`
	IdempotencyKey string `          pattern:"^[A-Za-z0-9._:-]+$"           header:"Idempotency-Key" required:"true" minLength:"16" maxLength:"128"`
	Body           apiTypes.ServiceMoveRequest
}

func (s *Server) registerServiceMove() {
	const path = "/services/{id}/move"
	taskSchema := openAPISchema[apiTypes.TaskAccepted](
		s.API.OpenAPI().Components.Schemas,
		"TaskAccepted",
	)
	huma.Register(s.API, huma.Operation{
		OperationID: "service.move", Method: http.MethodPost, Path: path,
		Summary: "Move a stateless Service to another Host", Tags: []string{"Service"}, DefaultStatus: http.StatusAccepted,
		Errors: []int{http.StatusServiceUnavailable},
		Responses: map[string]*huma.Response{
			"202": {
				Description: http.StatusText(http.StatusAccepted),
				Content: map[string]*huma.MediaType{
					"application/json": {Schema: taskSchema},
				},
			},
		},
	}, s.moveService)
	s.setRoutePolicy("POST /api/v1"+path, routePolicy{body: jsonBody})
}

func (s *Server) moveService(
	ctx context.Context,
	input *serviceMoveInput,
) (*releaseGroupMutationOutput, error) {
	if s.serviceMoves == nil {
		return nil, errs.New(errs.KindRequestUnavailable, "Service Move is unavailable")
	}
	response, err := s.serviceMoves.MoveService(ctx, input.ID, releaseoperation.ServiceMoveInput{
		DestinationHostID: input.Body.DestinationHostID,
		EdgeHostID:        input.Body.EdgeHostID,
		SourceReleaseID:   input.Body.SourceReleaseID,
		After:             slices.Clone(input.Body.After),
	}, input.IdempotencyKey)
	if err != nil {
		return nil, normalizeProjectError(err)
	}
	return s.releaseGroupMutationResponse(response), nil
}
