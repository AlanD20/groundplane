package handlers

import (
	"context"
	"encoding/json"
	"net/http"

	"github.com/AlanD20/groundplane/internal/common/backingchange"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/controller/backingservices"
	"github.com/AlanD20/groundplane/internal/infra/etcd/idempotency"
	apiTypes "github.com/AlanD20/groundplane/pkg/api"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/danielgtaylor/huma/v2"
)

const backingPostgresRuntimeChangeReviewPath = backingservices.BackingPostgresRuntimeChangeApplyRoute + "/review"

type BackingPostgresRuntimeChangeOperator interface {
	Review(
		context.Context,
		backingservices.PostgresRuntimeChangeReviewRequest,
	) (backingservices.PostgresRuntimeChangeReviewSummary, error)
	Apply(
		context.Context,
		string,
		backingservices.PostgresRuntimeChangeApplyRequest,
	) (idempotency.IdempotencyResponse, error)
	RuntimeSettings(context.Context, string) (backingservices.SavedPostgresRuntimeSettings, error)
	SaveRuntimeSettings(
		context.Context,
		string,
		string,
		string,
		*backingservices.PostgresRuntimeChangeSettings,
	) (idempotency.IdempotencyResponse, error)
}

type backingPostgresRuntimeChangeReviewInput struct {
	ProjectID string `path:"project_id" pattern:"^prj_[0-9A-HJKMNP-TV-Z]{26}$"`
	Body      apiTypes.BackingPostgresRuntimeChangeReviewRequest
}

type backingPostgresRuntimeChangeApplyInput struct {
	ProjectID string `path:"project_id" pattern:"^prj_[0-9A-HJKMNP-TV-Z]{26}$"`
	Key       string `header:"Idempotency-Key" required:"true" minLength:"16" maxLength:"128" pattern:"^[A-Za-z0-9._:-]+$"`
	Body      apiTypes.BackingPostgresRuntimeChangeApplyRequest
}

type backingPostgresRuntimeChangeReviewOutput struct {
	Body apiTypes.BackingPostgresRuntimeChangeReview
}

type backingPostgresRuntimeChangeRoutes struct {
	server   *Server
	operator BackingPostgresRuntimeChangeOperator
}

func (s *Server) registerBackingPostgresRuntimeChange(operator BackingPostgresRuntimeChangeOperator) {
	routes := backingPostgresRuntimeChangeRoutes{server: s, operator: operator}
	routes.registerSettings()
	s.setRoutePolicy("POST /api/v1"+backingPostgresRuntimeChangeReviewPath, routePolicy{
		body: jsonBody, validateJSON: validateBackingPostgresRuntimeChangeReviewJSON,
	})
	huma.Register(s.API, huma.Operation{
		OperationID: "backing-service.runtime-change.review", Method: http.MethodPost, Path: backingPostgresRuntimeChangeReviewPath,
		Summary: "Review a PostgreSQL Backing Service runtime change", Tags: []string{"Backing service"},
		Errors:      []int{http.StatusConflict, http.StatusServiceUnavailable},
		Middlewares: huma.Middlewares{s.rejectTaskMutationQuery},
	}, routes.review)

	const applyPath = backingservices.BackingPostgresRuntimeChangeApplyRoute
	s.setRoutePolicy("POST /api/v1"+applyPath, routePolicy{
		body: jsonBody, validateJSON: validateBackingPostgresRuntimeChangeApplyJSON,
	})
	huma.Register(s.API, huma.Operation{
		OperationID: "backing-service.runtime-change.apply", Method: http.MethodPost, Path: applyPath,
		Summary: "Apply the reviewed PostgreSQL runtime change", Tags: []string{"Backing service"},
		DefaultStatus: http.StatusAccepted,
		Errors:        []int{http.StatusConflict, http.StatusServiceUnavailable},
		Middlewares:   huma.Middlewares{s.rejectTaskMutationQuery},
		Responses: attachMutationResponses(
			openAPISchema[apiTypes.TaskAccepted](s.API.OpenAPI().Components.Schemas, "TaskAccepted"),
		),
	}, routes.apply)
}

func validateBackingPostgresRuntimeChangeReviewJSON(body []byte) error {
	var request apiTypes.BackingPostgresRuntimeChangeReviewRequest
	return json.Unmarshal(body, &request)
}

func validateBackingPostgresRuntimeChangeApplyJSON(body []byte) error {
	var request apiTypes.BackingPostgresRuntimeChangeApplyRequest
	return json.Unmarshal(body, &request)
}

func (routes backingPostgresRuntimeChangeRoutes) review(
	ctx context.Context,
	input *backingPostgresRuntimeChangeReviewInput,
) (
	*backingPostgresRuntimeChangeReviewOutput, error,
) {
	if routes.operator == nil {
		return nil, errs.New(errs.KindRequestUnavailable, "PostgreSQL Backing Service runtime review is unavailable")
	}
	summary, err := routes.operator.Review(ctx, backingservices.PostgresRuntimeChangeReviewRequest{
		ProjectID: input.ProjectID, ReviewID: ids.New(ids.KindPlan), Maintenance: input.Body.Maintenance,
		Settings: postgresRuntimeSettings(input.Body.BackingPostgresRuntimeChangeSettings),
	})
	if err != nil {
		return nil, normalizeProjectError(err)
	}
	consumers := make([]apiTypes.BackingInstanceRestoreConsumer, 0, len(summary.AffectedConsumers))
	for _, consumer := range summary.AffectedConsumers {
		consumers = append(consumers, apiTypes.BackingInstanceRestoreConsumer(consumer))
	}
	return &backingPostgresRuntimeChangeReviewOutput{Body: apiTypes.BackingPostgresRuntimeChangeReview{
		ReviewID: summary.Approval.ID, ApprovalSHA256: summary.Approval.SHA256,
		BackingProjectID: summary.BackingProjectID, BackingServiceID: summary.BackingServiceID,
		EnvironmentID: summary.EnvironmentID, Mode: string(summary.Mode),
		Maintenance: summary.Maintenance, ApplyAvailable: summary.ApplyAvailable,
		ConnectionsReconnectAtCutover: summary.ConnectionsReconnectAtCutover,
		RollbackRequiresWriteDecision: summary.RollbackRequiresWriteDecision,
		PriorVolumeID:                 summary.PriorVolumeID, CandidateVolumeID: summary.CandidateVolumeID, AffectedConsumers: consumers,
		Config: apiTypes.BackingPostgresRuntimeChangeConfigDiff{
			Current: postgresRuntimeChangeConfig(
				summary.Config.Current,
			), Proposed: postgresRuntimeChangeConfig(summary.Config.Proposed),
			Startup: apiTypes.BackingPostgresRuntimeChangeStartupDiff(summary.Config.Startup),
		},
	}}, nil
}

func (routes backingPostgresRuntimeChangeRoutes) apply(
	ctx context.Context,
	input *backingPostgresRuntimeChangeApplyInput,
) (
	*taskMutationOutput, error,
) {
	if routes.operator == nil {
		return nil, errs.New(errs.KindRequestUnavailable, "PostgreSQL Backing Service runtime apply is unavailable")
	}
	response, err := routes.operator.Apply(ctx, input.Key, backingservices.PostgresRuntimeChangeApplyRequest{
		BackingProjectID: input.ProjectID, Maintenance: input.Body.Maintenance,
		Approval: workexecution.Input{ID: input.Body.ReviewID, SHA256: input.Body.ApprovalSHA256},
		Settings: postgresRuntimeSettings(input.Body.BackingPostgresRuntimeChangeSettings),
		After:    input.Body.After,
	})
	if err != nil {
		return nil, normalizeTaskRouteError(err)
	}
	return routes.server.taskMutationResponse(response), nil
}

func postgresRuntimeChangeConfig(
	source backingservices.PostgresRuntimeChangeConfig,
) apiTypes.BackingPostgresRuntimeChangeConfig {
	mounts := make([]apiTypes.BackingPostgresRuntimeChangeMount, 0, len(source.Mounts))
	for _, mount := range source.Mounts {
		mounts = append(mounts, apiTypes.BackingPostgresRuntimeChangeMount(mount))
	}
	return apiTypes.BackingPostgresRuntimeChangeConfig{
		Image: source.Image, CPUs: source.CPUs, MemoryBytes: source.MemoryBytes, Mounts: mounts,
		ShmSizeMiB: source.ShmSizeMiB, HealthIntervalSeconds: source.HealthIntervalSeconds,
		HealthTimeoutSeconds: source.HealthTimeoutSeconds, HealthStartPeriodSeconds: source.HealthStartPeriodSeconds,
		HealthRetries: source.HealthRetries, Parameters: source.Parameters, ConfigFile: source.ConfigFile,
	}
}

func postgresRuntimeSettings(
	input apiTypes.BackingPostgresRuntimeChangeSettings,
) backingservices.PostgresRuntimeChangeSettings {
	settings := backingservices.PostgresRuntimeChangeSettings{
		Image: input.Image, CPUs: input.CPUs, Memory: input.Memory, Command: input.Command,
		ShmSizeMiB: input.ShmSizeMiB, HealthIntervalSeconds: input.HealthIntervalSeconds,
		HealthTimeoutSeconds: input.HealthTimeoutSeconds, HealthStartPeriodSeconds: input.HealthStartPeriodSeconds,
		HealthRetries: input.HealthRetries, Parameters: input.Parameters, ConfigFile: input.ConfigFile,
	}
	if input.AdditionalVolumes != nil {
		mounts := make([]backingchange.PostgresAdditionalVolumeMount, 0, len(*input.AdditionalVolumes))
		for _, mount := range *input.AdditionalVolumes {
			mounts = append(mounts, backingchange.PostgresAdditionalVolumeMount(mount))
		}
		settings.AdditionalVolumes = &mounts
	}
	return settings
}
