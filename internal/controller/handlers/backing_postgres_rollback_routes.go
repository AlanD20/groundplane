package handlers

import (
	"context"
	"encoding/json"
	"net/http"

	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/controller/backingservices"
	"github.com/AlanD20/groundplane/internal/infra/etcd/idempotency"
	apiTypes "github.com/AlanD20/groundplane/pkg/api"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/danielgtaylor/huma/v2"
)

const backingPostgresRollbackReviewPath = backingservices.PostgresRollbackApplyRoute + "/review"

type BackingPostgresRollbackOperator interface {
	Review(
		context.Context,
		backingservices.PostgresRollbackReviewRequest,
	) (backingservices.PostgresRollbackReview, error)
	Apply(
		context.Context,
		string,
		backingservices.PostgresRollbackApplyRequest,
	) (idempotency.IdempotencyResponse, error)
}

type BackingPostgresRollbackScope struct {
	ProjectID     string `path:"project_id" pattern:"^prj_[0-9A-HJKMNP-TV-Z]{26}$"`
	RestoreTaskID string `path:"restore_task_id" pattern:"^task_[0-9A-HJKMNP-TV-Z]{26}$" doc:"Task ID of the published PostgreSQL restore or runtime change"`
}

type backingPostgresRollbackReviewInput struct {
	BackingPostgresRollbackScope
	Body apiTypes.BackingPostgresRollbackReviewRequest
}

type backingPostgresRollbackApplyInput struct {
	BackingPostgresRollbackScope
	Key  string `header:"Idempotency-Key" required:"true" minLength:"16" maxLength:"128" pattern:"^[A-Za-z0-9._:-]+$"`
	Body apiTypes.BackingPostgresRollbackApplyRequest
}

type backingPostgresRollbackReviewOutput struct {
	Body apiTypes.BackingPostgresRollbackReview
}

type backingPostgresRollbackRoutes struct {
	server   *Server
	operator BackingPostgresRollbackOperator
}

func (s *Server) registerBackingPostgresRollback(operator BackingPostgresRollbackOperator) {
	routes := backingPostgresRollbackRoutes{server: s, operator: operator}
	s.setRoutePolicy("POST /api/v1"+backingPostgresRollbackReviewPath, routePolicy{
		body: jsonBody, validateJSON: validateBackingPostgresRollbackReviewJSON,
	})
	huma.Register(s.API, huma.Operation{
		OperationID: "backing-service.restore.rollback.review", Method: http.MethodPost, Path: backingPostgresRollbackReviewPath,
		Summary: "Review rollback of a PostgreSQL restore or runtime change", Tags: []string{"Backing service"},
		Errors:      []int{http.StatusConflict, http.StatusServiceUnavailable},
		Middlewares: huma.Middlewares{s.rejectTaskMutationQuery},
	}, routes.review)

	const applyPath = backingservices.PostgresRollbackApplyRoute
	s.setRoutePolicy(
		"POST /api/v1"+applyPath,
		routePolicy{body: jsonBody, validateJSON: validateBackingPostgresRollbackApplyJSON},
	)
	huma.Register(s.API, huma.Operation{
		OperationID: "backing-service.restore.rollback.apply", Method: http.MethodPost, Path: applyPath,
		Summary: "Apply the reviewed PostgreSQL rollback", Tags: []string{"Backing service"},
		DefaultStatus: http.StatusAccepted,
		Errors:        []int{http.StatusConflict, http.StatusServiceUnavailable},
		Middlewares:   huma.Middlewares{s.rejectTaskMutationQuery},
		Responses: attachMutationResponses(
			openAPISchema[apiTypes.TaskAccepted](s.API.OpenAPI().Components.Schemas, "TaskAccepted"),
		),
	}, routes.apply)
}

func validateBackingPostgresRollbackReviewJSON(body []byte) error {
	var request apiTypes.BackingPostgresRollbackReviewRequest
	return json.Unmarshal(body, &request)
}

func validateBackingPostgresRollbackApplyJSON(body []byte) error {
	var request apiTypes.BackingPostgresRollbackApplyRequest
	return json.Unmarshal(body, &request)
}

func (routes backingPostgresRollbackRoutes) review(ctx context.Context, input *backingPostgresRollbackReviewInput) (
	*backingPostgresRollbackReviewOutput, error,
) {
	if routes.operator == nil {
		return nil, errs.New(errs.KindRequestUnavailable, "Backing Service rollback is unavailable")
	}
	review, err := routes.operator.Review(ctx, backingservices.PostgresRollbackReviewRequest{
		BackingProjectID: input.ProjectID, RestoreTaskID: input.RestoreTaskID,
		DiscardCandidateWrites: input.Body.DiscardCandidateWrites,
	})
	if err != nil {
		return nil, normalizeProjectError(err)
	}
	return &backingPostgresRollbackReviewOutput{Body: apiTypes.BackingPostgresRollbackReview{
		BackingProjectID: input.ProjectID, RestoreTaskID: input.RestoreTaskID,
		ReviewID: review.Approval.ID, ApprovalSHA256: review.Approval.SHA256,
		ApplyAvailable:          review.ApplyAvailable,
		CandidateMayHaveWritten: review.CandidateMayHaveWritten, DiscardCandidateWrites: review.DiscardCandidateWrites,
		OriginalVolumeID: review.OriginalVolumeID, CandidateVolumeID: review.CandidateVolumeID,
		OriginalBlueprintID: review.OriginalBlueprintID,
	}}, nil
}

func (routes backingPostgresRollbackRoutes) apply(
	ctx context.Context,
	input *backingPostgresRollbackApplyInput,
) (*taskMutationOutput, error) {
	if routes.operator == nil {
		return nil, errs.New(errs.KindRequestUnavailable, "Backing Service rollback is unavailable")
	}
	response, err := routes.operator.Apply(ctx, input.Key, backingservices.PostgresRollbackApplyRequest{
		BackingProjectID: input.ProjectID, RestoreTaskID: input.RestoreTaskID,
		Approval:               workexecution.Input{ID: input.Body.ReviewID, SHA256: input.Body.ApprovalSHA256},
		DiscardCandidateWrites: input.Body.DiscardCandidateWrites,
		After:                  input.Body.After,
	})
	if err != nil {
		return nil, normalizeTaskRouteError(err)
	}
	return routes.server.taskMutationResponse(response), nil
}
