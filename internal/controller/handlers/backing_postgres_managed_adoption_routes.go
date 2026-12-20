package handlers

import (
	"context"
	"encoding/json"
	"net/http"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/controller/backingservices"
	"github.com/AlanD20/groundplane/internal/infra/etcd/idempotency"
	apiTypes "github.com/AlanD20/groundplane/pkg/api"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/danielgtaylor/huma/v2"
)

type BackingPostgresManagedAdoptionOperator interface {
	Review(context.Context, string) (backingservices.ManagedPostgresAdoptionReview, error)
	Apply(
		context.Context,
		string,
		backingservices.ManagedPostgresAdoptionApplyRequest,
	) (idempotency.IdempotencyResponse, error)
}

type backingPostgresManagedAdoptionReviewInput struct {
	ProjectID string `path:"project_id" pattern:"^prj_[0-9A-HJKMNP-TV-Z]{26}$"`
}

type backingPostgresManagedAdoptionApplyInput struct {
	ProjectID string `path:"project_id" pattern:"^prj_[0-9A-HJKMNP-TV-Z]{26}$"`
	Key       string `header:"Idempotency-Key" required:"true" minLength:"16" maxLength:"128" pattern:"^[A-Za-z0-9._:-]+$"`
	Body      apiTypes.BackingPostgresManagedAdoptionApplyRequest
}

type backingPostgresManagedAdoptionReviewOutput struct {
	Body apiTypes.BackingPostgresManagedAdoptionReview
}

type backingPostgresManagedAdoptionRoutes struct {
	server   *Server
	operator BackingPostgresManagedAdoptionOperator
}

func (s *Server) registerBackingPostgresManagedAdoption(operator BackingPostgresManagedAdoptionOperator) {
	routes := backingPostgresManagedAdoptionRoutes{server: s, operator: operator}
	const apply = backingchange.ManagedPostgresAdoptionApplyRoute
	huma.Register(s.API, huma.Operation{
		OperationID: "backing-service.postgres-managed-adoption.review", Method: http.MethodPost, Path: apply + "/review",
		Summary: "Review adoption of a Direct PostgreSQL Backing Service", Tags: []string{"Backing service"},
		Errors: []int{
			http.StatusConflict,
			http.StatusServiceUnavailable,
		}, Middlewares: huma.Middlewares{s.rejectTaskMutationQuery},
	}, routes.review)
	s.setRoutePolicy("POST /api/v1"+apply, routePolicy{body: jsonBody, validateJSON: func(body []byte) error {
		var request apiTypes.BackingPostgresManagedAdoptionApplyRequest
		return json.Unmarshal(body, &request)
	}})
	huma.Register(s.API, huma.Operation{
		OperationID: "backing-service.postgres-managed-adoption.apply", Method: http.MethodPost, Path: apply,
		Summary: "Apply reviewed Managed PostgreSQL adoption", Tags: []string{"Backing service"}, DefaultStatus: http.StatusAccepted,
		Errors: []int{
			http.StatusConflict,
			http.StatusServiceUnavailable,
		}, Middlewares: huma.Middlewares{s.rejectTaskMutationQuery},
		Responses: attachMutationResponses(
			openAPISchema[apiTypes.TaskAccepted](s.API.OpenAPI().Components.Schemas, "TaskAccepted"),
		),
	}, routes.apply)
}

func (routes backingPostgresManagedAdoptionRoutes) review(
	ctx context.Context,
	input *backingPostgresManagedAdoptionReviewInput,
) (*backingPostgresManagedAdoptionReviewOutput, error) {
	if routes.operator == nil {
		return nil, errs.New(errs.KindRequestUnavailable, "Managed PostgreSQL adoption review is unavailable")
	}
	summary, err := routes.operator.Review(ctx, input.ProjectID)
	if err != nil {
		return nil, normalizeProjectError(err)
	}
	return &backingPostgresManagedAdoptionReviewOutput{Body: apiTypes.BackingPostgresManagedAdoptionReview{
		BackingProjectID: input.ProjectID, ReviewID: summary.Approval.ID, ApprovalSHA256: summary.Approval.SHA256,
		ExpiresAt: summary.ExpiresAt, StableAlias: summary.StableAlias, ConsumerCount: summary.ConsumerCount,
		UpstreamSubnet: summary.UpstreamSubnet, ProxyImage: summary.ProxyImage,
		ConnectionsReconnectAtCutover: true, ApplyAvailable: summary.ApplyAvailable,
	}}, nil
}

func (routes backingPostgresManagedAdoptionRoutes) apply(
	ctx context.Context,
	input *backingPostgresManagedAdoptionApplyInput,
) (*taskMutationOutput, error) {
	if routes.operator == nil {
		return nil, errs.New(errs.KindRequestUnavailable, "Managed PostgreSQL adoption Apply is unavailable")
	}
	response, err := routes.operator.Apply(ctx, input.Key, backingservices.ManagedPostgresAdoptionApplyRequest{
		ProjectID: input.ProjectID, Approval: workexecution.Input{ID: input.Body.ReviewID, SHA256: input.Body.ApprovalSHA256}, After: input.Body.After,
	})
	if err != nil {
		return nil, normalizeTaskRouteError(err)
	}
	return routes.server.taskMutationResponse(response), nil
}
