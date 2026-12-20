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

const backingInstanceRestoreReviewPath = backingservices.BackingInstanceRestoreApplyRoute + "/review"

type BackingInstanceRestoreReviewer interface {
	Review(
		context.Context,
		backingservices.InstanceRestoreReviewRequest,
	) (backingservices.PreparedInstanceRestoreReview, error)
}

type BackingInstanceRestoreApplier interface {
	Apply(context.Context, string, backingservices.InstanceRestoreApplyRequest) (idempotency.IdempotencyResponse, error)
}

type BackingInstanceRestoreOptions struct {
	Review BackingInstanceRestoreReviewer
	Apply  BackingInstanceRestoreApplier
	Ready  backingservices.InstanceRestoreApplyReadiness
}

type backingInstanceRestoreReviewInput struct {
	ProjectID string `path:"project_id" pattern:"^prj_[0-9A-HJKMNP-TV-Z]{26}$"`
	Body      apiTypes.BackingInstanceRestoreReviewRequest
}

type backingInstanceRestoreApplyInput struct {
	ProjectID string `path:"project_id" pattern:"^prj_[0-9A-HJKMNP-TV-Z]{26}$"`
	Key       string `header:"Idempotency-Key" required:"true" minLength:"16" maxLength:"128" pattern:"^[A-Za-z0-9._:-]+$"`
	Body      apiTypes.BackingInstanceRestoreApplyRequest
}

type backingInstanceRestoreReviewOutput struct {
	Body apiTypes.BackingInstanceRestoreReview
}

type backingInstanceRestoreRoutes struct {
	server  *Server
	options BackingInstanceRestoreOptions
}

func (s *Server) registerBackingInstanceRestore(options BackingInstanceRestoreOptions) {
	routes := backingInstanceRestoreRoutes{s, options}
	s.setRoutePolicy("POST /api/v1"+backingInstanceRestoreReviewPath, routePolicy{
		body: jsonBody, validateJSON: validateBackingInstanceRestoreReviewJSON,
	})
	huma.Register(s.API, huma.Operation{
		OperationID: "backing-service.restore.review", Method: http.MethodPost, Path: backingInstanceRestoreReviewPath,
		Summary: "Review a whole-instance Backing Service restore", Tags: []string{"Backing service"},
		Errors:      []int{http.StatusServiceUnavailable},
		Middlewares: huma.Middlewares{s.rejectTaskMutationQuery},
	}, routes.review)

	const applyPath = backingservices.BackingInstanceRestoreApplyRoute
	s.setRoutePolicy("POST /api/v1"+applyPath, routePolicy{
		body: jsonBody, validateJSON: validateBackingInstanceRestoreApplyJSON,
	})
	huma.Register(s.API, huma.Operation{
		OperationID: "backing-service.restore.apply", Method: http.MethodPost, Path: applyPath,
		Summary: "Apply the reviewed whole-instance Backing Service restore", Tags: []string{"Backing service"},
		DefaultStatus: http.StatusAccepted,
		Errors:        []int{http.StatusServiceUnavailable},
		Middlewares:   huma.Middlewares{s.rejectTaskMutationQuery},
		Responses: attachMutationResponses(
			openAPISchema[apiTypes.TaskAccepted](s.API.OpenAPI().Components.Schemas, "TaskAccepted"),
		),
	}, routes.apply)
}

func validateBackingInstanceRestoreReviewJSON(body []byte) error {
	var request apiTypes.BackingInstanceRestoreReviewRequest
	return json.Unmarshal(body, &request)
}

func validateBackingInstanceRestoreApplyJSON(body []byte) error {
	var request apiTypes.BackingInstanceRestoreApplyRequest
	return json.Unmarshal(body, &request)
}

func (routes backingInstanceRestoreRoutes) review(ctx context.Context, input *backingInstanceRestoreReviewInput) (
	*backingInstanceRestoreReviewOutput, error,
) {
	if err := routes.configured(); err != nil {
		return nil, err
	}
	review, err := routes.options.Review.Review(ctx, backingservices.InstanceRestoreReviewRequest{
		BackingProjectID: input.ProjectID, RecoveryPointID: input.Body.RecoveryPointID,
		Settings: postgresInstanceRestoreSettings(input.Body.Settings),
	})
	if err != nil {
		return nil, normalizeProjectError(err)
	}
	defer review.ClearRuntimeInputs()
	if _, err := routes.options.Ready(ctx, review); err != nil {
		return nil, normalizeProjectError(err)
	}
	summary := review.Summary
	consumers := make([]apiTypes.BackingInstanceRestoreConsumer, 0, len(summary.AffectedConsumers))
	for _, consumer := range summary.AffectedConsumers {
		consumers = append(consumers, apiTypes.BackingInstanceRestoreConsumer(consumer))
	}
	var config *apiTypes.BackingPostgresRuntimeChangeConfigDiff
	if summary.Config != nil {
		config = &apiTypes.BackingPostgresRuntimeChangeConfigDiff{
			Current: postgresRuntimeChangeConfig(
				summary.Config.Current,
			), Proposed: postgresRuntimeChangeConfig(summary.Config.Proposed),
			Startup: apiTypes.BackingPostgresRuntimeChangeStartupDiff(summary.Config.Startup),
		}
	}
	return &backingInstanceRestoreReviewOutput{Body: apiTypes.BackingInstanceRestoreReview{
		ReviewID: summary.ReviewID, ApprovalSHA256: summary.ApprovalSHA256, BackingProjectID: summary.BackingProjectID,
		BackingServiceID: summary.BackingServiceID, RecoveryPointID: summary.RecoveryPointID, RecoveryFormat: summary.RecoveryFormat,
		SourceServerVersion: summary.SourceServerVersion, CandidateImage: summary.CandidateImage, CandidateVolumeID: summary.CandidateVolumeID,
		PriorVolumeID: summary.PriorVolumeID, PrimaryAbsent: summary.PrimaryAbsent, Mode: string(summary.Mode),
		Maintenance: summary.Maintenance, AffectedConsumers: consumers, Config: config,
	}}, nil
}

func (routes backingInstanceRestoreRoutes) apply(
	ctx context.Context,
	input *backingInstanceRestoreApplyInput,
) (*taskMutationOutput, error) {
	if err := routes.configured(); err != nil {
		return nil, err
	}
	response, err := routes.options.Apply.Apply(ctx, input.Key, backingservices.InstanceRestoreApplyRequest{
		BackingProjectID: input.ProjectID, RecoveryPointID: input.Body.RecoveryPointID,
		Approval: workexecution.Input{ID: input.Body.ReviewID, SHA256: input.Body.ApprovalSHA256},
		After:    input.Body.After,
		Settings: postgresInstanceRestoreSettings(input.Body.Settings),
	})
	if err != nil {
		return nil, normalizeTaskRouteError(err)
	}
	return routes.server.taskMutationResponse(response), nil
}

func (routes backingInstanceRestoreRoutes) configured() error {
	if routes.options.Review == nil || routes.options.Apply == nil || routes.options.Ready == nil {
		return errs.New(errs.KindRequestUnavailable, "Backing Service instance restore is unavailable")
	}
	return nil
}

func postgresInstanceRestoreSettings(
	input *apiTypes.BackingPostgresRuntimeChangeSettings,
) *backingservices.PostgresRuntimeChangeSettings {
	if input == nil {
		return nil
	}
	settings := postgresRuntimeSettings(*input)
	return &settings
}
