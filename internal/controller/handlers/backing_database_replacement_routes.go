package handlers

import (
	"context"
	"encoding/json"
	"net/http"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/controller/backingservices"
	"github.com/AlanD20/groundplane/internal/infra/etcd/idempotency"
	apiTypes "github.com/AlanD20/groundplane/pkg/api"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/danielgtaylor/huma/v2"
)

const backingDatabaseReplacementReviewPath = change.DatabaseReplacementApplyRoute + "/review"

type BackingDatabaseReplacementReviewer interface {
	Review(
		context.Context,
		backingservices.DatabaseReplacementReviewRequest,
	) (backingservices.PreparedDatabaseReplacementReview, error)
}

type BackingDatabaseReplacementApplier interface {
	Apply(
		context.Context,
		string,
		backingservices.DatabaseReplacementApplyRequest,
	) (idempotency.IdempotencyResponse, error)
}

type BackingDatabaseReplacementOptions struct {
	Review BackingDatabaseReplacementReviewer
	Apply  BackingDatabaseReplacementApplier
	Ready  backingservices.DatabaseReplacementApplyReadiness
}

type backingDatabaseReplacementReviewInput struct {
	ProjectID string `path:"project_id" pattern:"^prj_[0-9A-HJKMNP-TV-Z]{26}$"`
	Body      apiTypes.BackingDatabaseReplacementReviewRequest
}

type backingDatabaseReplacementApplyInput struct {
	ProjectID string `path:"project_id" pattern:"^prj_[0-9A-HJKMNP-TV-Z]{26}$"`
	Key       string `header:"Idempotency-Key" required:"true" minLength:"16" maxLength:"128" pattern:"^[A-Za-z0-9._:-]+$"`
	Body      apiTypes.BackingDatabaseReplacementApplyRequest
}

type backingDatabaseReplacementReviewOutput struct {
	Body apiTypes.BackingDatabaseReplacementReview
}

type backingDatabaseReplacementRoutes struct {
	server  *Server
	options BackingDatabaseReplacementOptions
}

func (s *Server) registerBackingDatabaseReplacement(options BackingDatabaseReplacementOptions) {
	routes := backingDatabaseReplacementRoutes{server: s, options: options}
	s.setRoutePolicy("POST /api/v1"+backingDatabaseReplacementReviewPath, routePolicy{body: jsonBody,
		validateJSON: func(body []byte) error {
			var request apiTypes.BackingDatabaseReplacementReviewRequest
			return json.Unmarshal(body, &request)
		}})
	huma.Register(s.API, huma.Operation{
		OperationID: "backing-service.database-replacement.review", Method: http.MethodPost, Path: backingDatabaseReplacementReviewPath,
		Summary: "Review replacement of a PostgreSQL instance from one database recovery point", Tags: []string{"Backing service"},
		Errors: []int{
			http.StatusConflict,
			http.StatusServiceUnavailable,
		}, Middlewares: huma.Middlewares{s.rejectTaskMutationQuery},
	}, routes.review)

	const applyPath = change.DatabaseReplacementApplyRoute
	s.setRoutePolicy("POST /api/v1"+applyPath, routePolicy{body: jsonBody, validateJSON: func(body []byte) error {
		var request apiTypes.BackingDatabaseReplacementApplyRequest
		return json.Unmarshal(body, &request)
	}})
	huma.Register(s.API, huma.Operation{
		OperationID: "backing-service.database-replacement.apply", Method: http.MethodPost, Path: applyPath,
		Summary: "Replace the PostgreSQL instance with the reviewed database and exclusions", Tags: []string{"Backing service"},
		DefaultStatus: http.StatusAccepted, Errors: []int{http.StatusConflict, http.StatusServiceUnavailable},
		Middlewares: huma.Middlewares{s.rejectTaskMutationQuery},
		Responses: attachMutationResponses(
			openAPISchema[apiTypes.TaskAccepted](s.API.OpenAPI().Components.Schemas, "TaskAccepted"),
		),
	}, routes.apply)
}

func (routes backingDatabaseReplacementRoutes) review(
	ctx context.Context,
	input *backingDatabaseReplacementReviewInput,
) (
	*backingDatabaseReplacementReviewOutput, error,
) {
	if err := routes.configured(); err != nil {
		return nil, err
	}
	source := input.Body.BackingDatabaseReplacementSource
	review, err := routes.options.Review.Review(ctx, backingservices.DatabaseReplacementReviewRequest{
		BackingProjectID: input.ProjectID, SourceEnvironmentID: source.SourceEnvironmentID, SourceID: source.SourceID,
		RecoveryPointID: source.RecoveryPointID,
	})
	if err != nil {
		return nil, normalizeProjectError(err)
	}
	defer review.ClearRuntimeInputs()
	guards, err := routes.options.Ready(ctx, review)
	if err != nil {
		kind, _ := errs.KindOf(err)
		if kind != errs.KindAgentReadinessChanged && kind != errs.KindRequestUnavailable &&
			kind != errs.KindStrategyNotImplemented {
			return nil, normalizeProjectError(err)
		}
	}
	presented, renderErr := databaseReplacementReviewOutput(source, review, err == nil && len(guards) != 0)
	if renderErr != nil {
		return nil, normalizeProjectError(renderErr)
	}
	return &backingDatabaseReplacementReviewOutput{Body: presented}, nil
}

func databaseReplacementReviewOutput(
	source apiTypes.BackingDatabaseReplacementSource,
	review backingservices.PreparedDatabaseReplacementReview,
	ready bool,
) (apiTypes.BackingDatabaseReplacementReview, error) {
	plan := review.Plan
	var image string
	if managed := review.ManagedPreparation; managed != nil {
		runtime, err := executionplan.OpenManagedPostgresPreparation(
			plan,
			managed.Authority,
			managed.AuthorityInput,
			managed.Authority.HostID,
			managed.RuntimeInput,
		)
		if err != nil {
			return apiTypes.BackingDatabaseReplacementReview{}, err
		}
		image = runtime.GetImageReference()
	} else {
		runtime, err := executionplan.OpenBackingInstanceRuntime(review.Runtime, plan)
		if err != nil {
			return apiTypes.BackingDatabaseReplacementReview{}, err
		}
		image = runtime.GetImageReference()
	}
	consumers := make([]apiTypes.BackingInstanceRestoreConsumer, 0, len(review.AffectedConsumers))
	for _, consumer := range review.AffectedConsumers {
		consumers = append(consumers, apiTypes.BackingInstanceRestoreConsumer(consumer))
	}
	databases := make([]apiTypes.BackingDatabaseReplacementImpact, 0, len(review.Impact.Databases))
	for _, row := range review.Impact.Databases {
		databases = append(
			databases,
			apiTypes.BackingDatabaseReplacementImpact{Database: row.Database, Change: string(row.Change),
				InCurrentInventory: row.InCurrentInventory, RetainedConsumerAttachIDs: append([]string{}, row.RetainedConsumerAttachIDs...),
				ExcludedConsumerAttachIDs: append([]string{}, row.ExcludedConsumerAttachIDs...)},
		)
	}
	return apiTypes.BackingDatabaseReplacementReview{BackingDatabaseReplacementSource: source,
		BackingProjectID: plan.BackingProject, BackingServiceID: plan.Service, SourceTenantID: review.Origin.TenantID,
		SourceProjectID: review.Origin.ProjectID, ReviewID: review.Approval.Plan.ID, ApprovalSHA256: review.Approval.Plan.SHA256,
		ExclusionsID: review.Approval.Exclusions.ID, ExclusionsSHA256: review.Approval.Exclusions.SHA256,
		SelectedDatabase: plan.Database, RecoveryFormat: string(review.Selection.Point.Record.SourceFormat), CandidateImage: image,
		PriorVolumeID: plan.PriorVolume, CandidateVolumeID: plan.CandidateVolume, Mode: string(plan.Mode), Maintenance: plan.Maintenance,
		ApplyAvailable: ready, Databases: databases, AffectedConsumers: consumers}, nil
}

func (routes backingDatabaseReplacementRoutes) apply(
	ctx context.Context,
	input *backingDatabaseReplacementApplyInput,
) (*taskMutationOutput, error) {
	if err := routes.configured(); err != nil {
		return nil, err
	}
	body := input.Body
	if !body.ConfirmExclusions {
		return nil, errs.New(
			errs.KindValidationFailed,
			"Confirm the reviewed databases and consumer access excluded from the replacement",
		)
	}
	response, err := routes.options.Apply.Apply(ctx, input.Key, backingservices.DatabaseReplacementApplyRequest{
		BackingProjectID: input.ProjectID, SourceEnvironmentID: body.SourceEnvironmentID, SourceID: body.SourceID,
		RecoveryPointID: body.RecoveryPointID, Plan: workexecution.Input{ID: body.ReviewID, SHA256: body.ApprovalSHA256},
		Exclusions: workexecution.Input{ID: body.ExclusionsID, SHA256: body.ExclusionsSHA256}, After: body.After,
	})
	if err != nil {
		return nil, normalizeTaskRouteError(err)
	}
	return routes.server.taskMutationResponse(response), nil
}

func (routes backingDatabaseReplacementRoutes) configured() error {
	if routes.options.Review == nil || routes.options.Apply == nil || routes.options.Ready == nil {
		return errs.New(errs.KindRequestUnavailable, "Backing Service database replacement is unavailable")
	}
	return nil
}
