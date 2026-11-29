package handlers

import (
	"context"
	"log/slog"
	"net/http"
	"reflect"

	idempotencyrecord "github.com/AlanD20/groundplane/internal/infra/etcd/idempotency"
	etcdstore "github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	releasequeries "github.com/AlanD20/groundplane/internal/infra/etcd/releasequeries"
	servicerecord "github.com/AlanD20/groundplane/internal/infra/etcd/services"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/core"

	apiTypes "github.com/AlanD20/groundplane/pkg/api"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/danielgtaylor/huma/v2"
)

type ServiceReader interface {
	GetService(context.Context, string) (etcdstore.Versioned[servicerecord.ServiceRecord], error)
	GetServiceNativeCompose(context.Context, string, string) (string, error)
	ListServices(
		context.Context,
		string,
		etcdstore.PageRequest,
	) (etcdstore.Page[servicerecord.ServiceRecord], error)
}

type ServiceObserver interface {
	ObserveServices(
		context.Context,
		[]etcdstore.Versioned[servicerecord.ServiceRecord],
	) []apiTypes.ServiceObservation
}

type ServiceMutator interface {
	CreateService(
		context.Context,
		apiTypes.ServiceCreate,
		string,
	) (idempotencyrecord.IdempotencyResponse, error)
	EditService(
		context.Context,
		string,
		apiTypes.ServiceEdit,
		string,
	) (idempotencyrecord.IdempotencyResponse, error)
	RemoveService(
		context.Context,
		string,
		apiTypes.TaskRunAfterRequest,
		string,
	) (idempotencyrecord.IdempotencyResponse, error)
	StartService(
		context.Context,
		string,
		apiTypes.TaskRunAfterRequest,
		string,
	) (idempotencyrecord.IdempotencyResponse, error)
	StopService(
		context.Context,
		string,
		apiTypes.TaskRunAfterRequest,
		string,
	) (idempotencyrecord.IdempotencyResponse, error)
	DestroyService(
		context.Context,
		string,
		apiTypes.TaskRunAfterRequest,
		string,
	) (idempotencyrecord.IdempotencyResponse, error)
}

type serviceListInput struct {
	Environment string `query:"environment" required:"true"  pattern:"^env_[0-9A-HJKMNP-TV-Z]{26}$"`
	Limit       int    `query:"limit"       required:"false"`
	Cursor      string `query:"cursor"      required:"false"`
}

type servicePageOutput struct {
	Body apiTypes.Page[apiTypes.Service]
}

type serviceShowInput struct {
	ID string `path:"id" pattern:"^svc_[0-9A-HJKMNP-TV-Z]{26}$"`
}

type serviceCreateInput struct {
	IdempotencyKey string `header:"Idempotency-Key" required:"true" minLength:"16" maxLength:"128" pattern:"^[A-Za-z0-9._:-]+$"`
	Body           apiTypes.ServiceCreate
}

type serviceEditInput struct {
	ID             string `path:"id" pattern:"^svc_[0-9A-HJKMNP-TV-Z]{26}$"`
	IdempotencyKey string `          pattern:"^[A-Za-z0-9._:-]+$"           header:"Idempotency-Key" required:"true" minLength:"16" maxLength:"128"`
	Body           apiTypes.ServiceEdit
}

type serviceRemoveInput struct {
	ID             string                        `path:"id" pattern:"^svc_[0-9A-HJKMNP-TV-Z]{26}$"`
	IdempotencyKey string                        `          pattern:"^[A-Za-z0-9._:-]+$"           header:"Idempotency-Key" required:"true"  minLength:"16" maxLength:"128"`
	Body           *apiTypes.TaskRunAfterRequest `                                                                          required:"false"`
}

type serviceDetailOutput struct{ Body apiTypes.ServiceDetail }

type serviceMutationOutput struct {
	Status      int
	ContentType string `header:"Content-Type"`
	Body        func(huma.Context)
}

func (s *Server) registerServices() {
	s.registerServiceLifecycleRoutes()
	serviceSchema := s.API.OpenAPI().Components.Schemas.Schema(
		reflect.TypeFor[apiTypes.Service](),
		true,
		"Service",
	)
	huma.Register(s.API, huma.Operation{
		OperationID: "service.list", Method: http.MethodGet, Path: "/services",
		Summary: "List services", Tags: []string{"Service"},
		Middlewares: huma.Middlewares{s.validateServiceListQuery},
	}, s.listServices)
	huma.Register(
		s.API,
		huma.Operation{
			OperationID: "service.show",
			Method:      http.MethodGet,
			Path:        "/services/{id}",
			Summary:     "Show a service",
			Tags:        []string{"Service"},
		},
		s.showService,
	)
	huma.Register(s.API, huma.Operation{
		OperationID:   "service.create",
		Method:        http.MethodPost,
		Path:          "/services",
		Summary:       "Create a service",
		Tags:          []string{"Service"},
		DefaultStatus: http.StatusCreated,
		Responses: map[string]*huma.Response{
			"201": {
				Description: http.StatusText(http.StatusCreated),
				Content: map[string]*huma.MediaType{
					"application/json": {Schema: serviceSchema},
				},
			},
		},
	}, s.createService)
	huma.Register(s.API, huma.Operation{
		OperationID:   "service.edit",
		Method:        http.MethodPatch,
		Path:          "/services/{id}",
		Summary:       "Edit a service's direct desired fields",
		Tags:          []string{"Service"},
		DefaultStatus: http.StatusOK,
		Responses: map[string]*huma.Response{
			"200": {
				Description: http.StatusText(http.StatusOK),
				Content: map[string]*huma.MediaType{
					"application/json": {Schema: serviceSchema},
				},
			},
		},
	}, s.editService)
	taskSchema := s.API.OpenAPI().Components.Schemas.Schema(
		reflect.TypeFor[apiTypes.TaskAccepted](),
		true,
		"TaskAccepted",
	)
	huma.Register(s.API, huma.Operation{
		OperationID: "service.remove", Method: http.MethodDelete, Path: "/services/{id}",
		Summary: "Remove a service", Tags: []string{"Service"}, DefaultStatus: http.StatusAccepted,
		Responses: map[string]*huma.Response{
			"202": {
				Description: http.StatusText(http.StatusAccepted),
				Content:     map[string]*huma.MediaType{"application/json": {Schema: taskSchema}},
			},
		},
	}, s.removeService)
	s.setRoutePolicy("POST /api/v1/services", routePolicy{body: jsonBody})
	s.setRoutePolicy("PATCH /api/v1/services/{id}", routePolicy{body: jsonBody})
	s.setRoutePolicy("DELETE /api/v1/services/{id}", routePolicy{})
}

func (s *Server) listServices(
	ctx context.Context,
	request *serviceListInput,
) (*servicePageOutput, error) {
	if s.services == nil {
		return nil, errs.New(errs.KindInternal, "Service reader is not configured")
	}
	pageRequest, err := serviceListRequest(request.Environment, request.Limit, request.Cursor)
	if err != nil {
		return nil, normalizeProjectError(err)
	}
	page, err := s.services.ListServices(ctx, request.Environment, pageRequest)
	if err != nil {
		return nil, normalizeProjectError(err)
	}
	response := apiTypes.Page[apiTypes.Service]{
		Items: make([]apiTypes.Service, len(page.Items)), NextCursor: page.NextCursor,
	}
	for index, item := range page.Items {
		response.Items[index] = serviceResponse(item.Record)
	}
	observations := s.observeServices(ctx, page.Items)
	for index := range response.Items {
		response.Items[index].Observation = &observations[index]
	}
	return &servicePageOutput{Body: response}, nil
}

func (s *Server) showService(
	ctx context.Context,
	request *serviceShowInput,
) (*serviceDetailOutput, error) {
	if s.services == nil {
		return nil, errs.New(errs.KindInternal, "Service reader is not configured")
	}
	record, err := s.services.GetService(ctx, request.ID)
	if err != nil {
		return nil, normalizeProjectError(err)
	}
	nativeCompose, err := s.services.GetServiceNativeCompose(
		ctx,
		record.Record.EnvironmentID,
		record.Record.Desired.Name,
	)
	if err != nil {
		return nil, normalizeProjectError(err)
	}
	if s.releases == nil {
		return nil, errs.New(errs.KindInternal, "release reader is not configured")
	}
	ledger, err := s.releases.List(ctx, releasequeries.ReleasePageRequest{
		EnvironmentID: record.Record.EnvironmentID,
		ServiceID:     record.Record.Desired.ID,
		Limit:         50,
	})
	if err != nil {
		return nil, normalizeProjectError(err)
	}
	service := serviceResponse(record.Record)
	observations := s.observeServices(
		ctx,
		[]etcdstore.Versioned[servicerecord.ServiceRecord]{record},
	)
	service.Observation = &observations[0]
	var move *apiTypes.ServiceMoveContext
	if s.serviceMoves != nil && s.serviceMoveReviews != nil &&
		len(ledger.Items) > 0 && ledger.Items[0].Projection.ServingReleaseID != "" {
		move, err = s.serviceMoveReviews.ReviewServiceMove(ctx, record)
		if err != nil {
			return nil, normalizeProjectError(err)
		}
		if move != nil && ledger.Items[0].Projection.ServingReleaseID != move.SourceReleaseID {
			move = nil
		}
	}
	return &serviceDetailOutput{Body: apiTypes.ServiceDetail{
		Service:       service,
		NativeCompose: nativeCompose,
		ReleaseLedger: releasePageResponse(ledger),
		Move:          move,
	}}, nil
}

func (s *Server) observeServices(
	ctx context.Context, records []etcdstore.Versioned[servicerecord.ServiceRecord],
) []apiTypes.ServiceObservation {
	if s.serviceObservations != nil {
		return s.serviceObservations.ObserveServices(ctx, records)
	}
	result := make([]apiTypes.ServiceObservation, len(records))
	for index := range result {
		result[index].State = apiTypes.ServiceObservationUnavailable
	}
	return result
}

func (s *Server) createService(
	ctx context.Context,
	request *serviceCreateInput,
) (*serviceMutationOutput, error) {
	if s.serviceMutations == nil {
		return nil, errs.New(errs.KindInternal, "Service mutator is not configured")
	}
	response, err := s.serviceMutations.CreateService(ctx, request.Body, request.IdempotencyKey)
	if err != nil {
		normalized := normalizeProjectError(err)
		if kind, ok := errs.KindOf(normalized); ok && kind == errs.KindInternal && s.Logger != nil {
			s.Logger.Error(
				"controller: create Service",
				slog.String("service_name", request.Body.Name),
				slog.Any("error", err),
			)
		}
		return nil, normalized
	}
	return s.serviceMutationResponse(response), nil
}

func (s *Server) editService(
	ctx context.Context,
	request *serviceEditInput,
) (*serviceMutationOutput, error) {
	if s.serviceMutations == nil {
		return nil, errs.New(errs.KindInternal, "Service mutator is not configured")
	}
	response, err := s.serviceMutations.EditService(
		ctx,
		request.ID,
		request.Body,
		request.IdempotencyKey,
	)
	if err != nil {
		return nil, normalizeProjectError(err)
	}
	return s.serviceMutationResponse(response), nil
}

func (s *Server) removeService(
	ctx context.Context,
	request *serviceRemoveInput,
) (*serviceMutationOutput, error) {
	if s.serviceMutations == nil {
		return nil, errs.New(errs.KindInternal, "Service mutator is not configured")
	}
	response, err := s.serviceMutations.RemoveService(
		ctx,
		request.ID,
		taskRunAfter(request.Body),
		request.IdempotencyKey,
	)
	if err != nil {
		if s.Logger != nil {
			s.Logger.Error(
				"controller: remove Service",
				slog.String("service_id", request.ID),
				slog.Any("error", err),
			)
		}
		return nil, normalizeProjectError(err)
	}
	return s.serviceMutationResponse(response), nil
}

func (s *Server) serviceMutationResponse(
	response idempotencyrecord.IdempotencyResponse,
) *serviceMutationOutput {
	return &serviceMutationOutput{
		Status:      response.Status,
		ContentType: response.ContentKind,
		Body: func(ctx huma.Context) {
			ctx.SetStatus(response.Status)
			if _, err := ctx.BodyWriter().Write(response.Body); err != nil && s.Logger != nil {
				s.Logger.Error(
					"controller: write Service mutation response",
					slog.Any("error", err),
				)
			}
		},
	}
}

func serviceListRequest(
	environmentID string,
	limit int,
	cursor string,
) (etcdstore.PageRequest, error) {
	if ids.Validate(ids.KindEnvironment, environmentID) != nil {
		return etcdstore.PageRequest{}, errs.New(
			errs.KindValidationFailed,
			"Service list requires a stable Environment id",
		)
	}
	if limit < 0 {
		return etcdstore.PageRequest{}, errs.New(
			errs.KindValidationFailed,
			"Service list limit must be a positive integer",
		)
	}
	return etcdstore.PageRequest{Limit: limit, Cursor: cursor}, nil
}

func serviceResponse(record servicerecord.ServiceRecord) apiTypes.Service {
	return apiTypes.Service{
		ID:                           record.Desired.ID,
		EnvironmentID:                record.EnvironmentID,
		Name:                         record.Desired.Name,
		Image:                        record.Desired.Image,
		RuntimeIntent:                apiTypes.ServiceRuntimeIntent(record.Runtime.RuntimeIntent),
		Zones:                        append([]string(nil), record.Desired.Zones...),
		Strategy:                     string(record.Desired.Strategy),
		OnFailure:                    apiTypes.OnFailure(record.Desired.OnFailure),
		RollingReplicaTimeoutSeconds: record.Desired.RollingReplicaTimeoutSeconds,
		Replicas:                     record.Desired.Replicas,
		Healthcheck:                  serviceHealthcheckResponse(record.Desired.Healthcheck),
		Resources: apiTypes.ServiceResources{
			Mem:  record.Desired.Resources.Mem,
			CPUs: record.Desired.Resources.CPUs,
		},
		Command: append(
			[]string(nil),
			record.Desired.Command...),
		Entrypoint: append([]string(nil), record.Desired.Entrypoint...),
		WorkingDir: record.Desired.WorkingDir,
		User:       record.Desired.User,
		Mounts:     serviceMountResponses(record.Desired.Mounts),
		Aliases: serviceAliasResponse(
			record.Desired.Aliases,
		),
		DependsOn: serviceDependencyResponses(record.Desired.DependsOn),
		Expose:    append([]string(nil), record.Desired.Expose...),
		Restart:   record.Desired.Restart,
		Logging: apiTypes.ServiceLogging{
			MaxSize: record.Desired.Logging.MaxSize,
			MaxFile: record.Desired.Logging.MaxFile,
		},
		Adapter:          record.Desired.Adapter,
		AdapterVersion:   record.Desired.AdapterVersion,
		FactsPrefix:      record.Desired.FactsPrefix,
		Label:            record.Desired.Label,
		BackingNetworkID: record.BackingNetworkID,
	}
}

func serviceHealthcheckResponse(value core.Healthcheck) *apiTypes.ServiceHealthcheck {
	if value.Empty() {
		return nil
	}
	return &apiTypes.ServiceHealthcheck{
		Test: append([]string(nil), value.Test...), Disable: value.Disable,
		Interval:      value.Interval,
		Timeout:       value.Timeout,
		StartPeriod:   value.StartPeriod,
		StartInterval: value.StartInterval,
		Retries:       value.Retries,
	}
}

func serviceMountResponses(values []core.Mount) []apiTypes.ServiceMount {
	result := make([]apiTypes.ServiceMount, len(values))
	for index, value := range values {
		result[index] = apiTypes.ServiceMount{
			Volume: value.Volume,
			File:   value.File,
			Mount:  value.Mount,
			RO:     value.RO,
		}
	}
	return result
}

func serviceAliasResponse(values map[string][]string) map[string][]string {
	if len(values) == 0 {
		return nil
	}
	result := make(map[string][]string, len(values))
	for zone, aliases := range values {
		result[zone] = append([]string(nil), aliases...)
	}
	return result
}

func serviceDependencyResponses(
	values map[string]core.ServiceDependency,
) map[string]apiTypes.ServiceDependency {
	if len(values) == 0 {
		return nil
	}
	result := make(map[string]apiTypes.ServiceDependency, len(values))
	for name, dependency := range values {
		result[name] = apiTypes.ServiceDependency{
			Condition: dependency.Condition.String(),
			Phases:    dependency.PhaseStrings(),
		}
	}
	return result
}

func (s *Server) validateServiceListQuery(ctx huma.Context, next func(huma.Context)) {
	requestURL := ctx.URL()
	for key, values := range requestURL.Query() {
		if key != "environment" && key != "limit" && key != "cursor" {
			s.writeServiceProblem(ctx, "Service list query is invalid")
			return
		}
		if len(values) != 1 {
			s.writeServiceProblem(ctx, "Service list query contains duplicate values")
			return
		}
	}
	next(ctx)
}

func (s *Server) writeServiceProblem(ctx huma.Context, detail string) {
	if err := huma.WriteErr(s.API, ctx, http.StatusBadRequest, detail); err != nil &&
		s.Logger != nil {
		s.Logger.Error("controller: write Service request problem", slog.Any("error", err))
	}
}
