package handlers

import (
	"context"
	"net/http"
	"strconv"

	"github.com/AlanD20/groundplane/internal/controller/remotehost"
	"github.com/AlanD20/groundplane/internal/infra/etcd/idempotency"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/pkg/api"
	"github.com/danielgtaylor/huma/v2"
)

type RemoteHostOperator interface {
	ListRemoteHosts(context.Context, keyvalue.PageRequest) (api.Page[api.RemoteHost], error)
	ShowRemoteHost(context.Context, string) (api.RemoteHost, error)
	CreateRemoteHost(context.Context, string, string) (idempotency.IdempotencyResponse, error)
	RemoveRemoteHost(context.Context, string, string) (idempotency.IdempotencyResponse, error)
	RevokeRemoteHostEnrollment(context.Context, string, uint64, string) (idempotency.IdempotencyResponse, error)
}

type remoteHostRegistrationOperator interface {
	IssueRemoteHostRegistration(
		context.Context,
		string,
		api.RemoteHostRegistrationRequest,
		string,
	) (api.RemoteHostRegistration, error)
	RevealRemoteHostRegistration(context.Context, string, string) (api.RemoteHostRegistration, error)
	CancelRemoteHostRegistration(context.Context, string, string) error
}

type remoteHostRegistrationInput struct {
	RemoteHostPath
	RemoteHostWrite
	Body api.RemoteHostRegistrationRequest
}

type RemoteHostRegistrationID struct {
	RegistrationID string `query:"registration_id" required:"true" pattern:"^[0-7][0-9A-HJKMNP-TV-Z]{25}$"`
}

type remoteHostRegistrationRevealInput struct {
	RemoteHostPath
	RemoteHostRegistrationID
}

type remoteHostRegistrationCancelInput struct {
	RemoteHostPath
	RemoteHostWrite
	RemoteHostRegistrationID
}

type remoteHostRegistrationOutput struct {
	CacheControl string `header:"Cache-Control"`
	Body         api.RemoteHostRegistration
}

type RemoteHostPath struct {
	ID string `path:"id" pattern:"^host_[0-9A-HJKMNP-TV-Z]{26}$"`
}

type RemoteHostWrite struct {
	Key string `header:"Idempotency-Key" required:"true" minLength:"16" maxLength:"128" pattern:"^[A-Za-z0-9._:-]+$"`
}

type remoteHostListInput struct {
	Limit  int    `query:"limit" minimum:"1" maximum:"200"`
	Cursor string `query:"cursor" maxLength:"4096"`
}

type remoteHostCreateInput struct {
	RemoteHostWrite
	Body api.RemoteHostCreateRequest
}

type remoteHostRemoveInput struct {
	RemoteHostPath
	RemoteHostWrite
}

type remoteHostRevokeInput struct {
	RemoteHostPath
	RemoteHostWrite
	Generation uint64 `query:"generation" minimum:"1" required:"true"`
}

type remoteHostOutput struct{ Body api.RemoteHost }
type remoteHostListOutput struct{ Body api.Page[api.RemoteHost] }

type remoteHostRoutes struct {
	server   *Server
	operator RemoteHostOperator
}

func (s *Server) registerRemoteHosts(operator RemoteHostOperator) {
	routes := remoteHostRoutes{server: s, operator: operator}
	huma.Register(s.API, routes.operation("remote-host.list", http.MethodGet,
		remotehost.OperatorRoute, "List remote Hosts"), routes.list)
	huma.Register(
		s.API,
		routes.operation("remote-host.show", http.MethodGet, remotehost.HostRoute, "Show a remote Host"),
		routes.show,
	)

	create := routes.operation(
		"remote-host.create",
		http.MethodPost,
		remotehost.OperatorRoute,
		"Register a remote Host",
	)
	revoke := routes.operation("remote-host.revoke-enrollment", http.MethodDelete, remotehost.EnrollmentRoute,
		"Revoke a remote Host's exact Agent generation")
	remove := routes.operation("remote-host.remove", http.MethodDelete, remotehost.HostRoute,
		"Remove a never-enrolled remote Host and its registration")
	remove.Middlewares = append(remove.Middlewares, s.rejectTaskMutationBody, s.rejectTaskMutationQuery)
	remove.Errors = append(remove.Errors, http.StatusBadRequest, http.StatusConflict)
	registry := s.API.OpenAPI().Components.Schemas
	huma.Register(s.API, remoteHostMutation(create, http.StatusCreated,
		openAPISchema[api.RemoteHost](registry, "RemoteHost")), routes.create)
	huma.Register(s.API, remoteHostMutation(revoke, http.StatusNoContent, nil), routes.revoke)
	huma.Register(s.API, remoteHostMutation(remove, http.StatusNoContent, nil), routes.remove)
	issue := routes.operation("remote-host.issue-registration", http.MethodPost, remotehost.RegistrationRoute,
		"Issue a short-lived Agent registration")
	issue.DefaultStatus = http.StatusCreated
	huma.Register(s.API, issue, routes.issueRegistration)
	revealPath := remotehost.RegistrationRoute + "/reveal"
	reveal := routes.operation("remote-host.reveal-registration", http.MethodPost, revealPath,
		"Reveal a pending Agent registration's install command and secret")
	reveal.DefaultStatus = http.StatusOK
	reveal.Errors = append(reveal.Errors, http.StatusNotFound, http.StatusConflict)
	huma.Register(s.API, reveal, routes.revealRegistration)
	cancel := routes.operation("remote-host.cancel-registration", http.MethodDelete, remotehost.RegistrationRoute,
		"Cancel a pending Agent registration")
	cancel.DefaultStatus = http.StatusNoContent
	huma.Register(s.API, cancel, routes.cancelRegistration)
	s.setRoutePolicy("POST /api/v1"+remotehost.OperatorRoute, routePolicy{body: jsonBody})
	s.setRoutePolicy("POST /api/v1"+remotehost.RegistrationRoute, routePolicy{body: jsonBody})
	s.setRoutePolicy("POST /api/v1"+revealPath, routePolicy{body: bodyless})
}

func (routes remoteHostRoutes) operation(id, method, path, summary string) huma.Operation {
	return huma.Operation{
		OperationID: id, Method: method, Path: path, Summary: summary, Tags: []string{"Remote Hosts"},
		MaxBodyBytes: 32 * 1024, Errors: []int{http.StatusServiceUnavailable},
		Middlewares: huma.Middlewares{func(ctx huma.Context, next func(huma.Context)) {
			if routes.operator == nil {
				_ = huma.WriteErr(
					routes.server.API,
					ctx,
					http.StatusServiceUnavailable,
					"Remote Host enrollment is unavailable",
				)
				return
			}
			next(ctx)
		}},
	}
}

func remoteHostMutation(operation huma.Operation, status int, schema *huma.Schema) huma.Operation {
	operation.DefaultStatus = status
	response := &huma.Response{Description: http.StatusText(status)}
	if schema != nil {
		response.Content = map[string]*huma.MediaType{"application/json": {Schema: schema}}
	}
	operation.Responses = map[string]*huma.Response{strconv.Itoa(status): response}
	return operation
}

func (routes remoteHostRoutes) list(ctx context.Context, input *remoteHostListInput) (*remoteHostListOutput, error) {
	page, err := routes.operator.ListRemoteHosts(ctx, keyvalue.PageRequest{Limit: input.Limit, Cursor: input.Cursor})
	if err != nil {
		return nil, normalizeProjectError(err)
	}
	return &remoteHostListOutput{Body: page}, nil
}

func (routes remoteHostRoutes) show(ctx context.Context, input *RemoteHostPath) (*remoteHostOutput, error) {
	view, err := routes.operator.ShowRemoteHost(ctx, input.ID)
	if err != nil {
		return nil, normalizeProjectError(err)
	}
	return &remoteHostOutput{Body: view}, nil
}

func (routes remoteHostRoutes) create(
	ctx context.Context,
	input *remoteHostCreateInput,
) (*serviceMutationOutput, error) {
	return routes.mutation(routes.operator.CreateRemoteHost(ctx, input.Body.Name, input.Key))
}

func (routes remoteHostRoutes) revoke(
	ctx context.Context,
	input *remoteHostRevokeInput,
) (*serviceMutationOutput, error) {
	return routes.mutation(routes.operator.RevokeRemoteHostEnrollment(ctx, input.ID, input.Generation, input.Key))
}

func (routes remoteHostRoutes) remove(
	ctx context.Context,
	input *remoteHostRemoveInput,
) (*serviceMutationOutput, error) {
	return routes.mutation(routes.operator.RemoveRemoteHost(ctx, input.ID, input.Key))
}

func (routes remoteHostRoutes) issueRegistration(ctx context.Context,
	input *remoteHostRegistrationInput,
) (*remoteHostRegistrationOutput, error) {
	operator, ok := routes.operator.(remoteHostRegistrationOperator)
	if !ok {
		return nil, huma.Error503ServiceUnavailable("Remote Agent registration is unavailable")
	}
	result, err := operator.IssueRemoteHostRegistration(ctx, input.ID, input.Body, input.Key)
	if err != nil {
		return nil, normalizeProjectError(err)
	}
	return &remoteHostRegistrationOutput{CacheControl: "no-store", Body: result}, nil
}

func (routes remoteHostRoutes) revealRegistration(
	ctx context.Context,
	input *remoteHostRegistrationRevealInput,
) (*remoteHostRegistrationOutput, error) {
	operator, ok := routes.operator.(remoteHostRegistrationOperator)
	if !ok {
		return nil, huma.Error503ServiceUnavailable("Remote Agent registration is unavailable")
	}
	result, err := operator.RevealRemoteHostRegistration(ctx, input.ID, input.RegistrationID)
	if err != nil {
		return nil, normalizeProjectError(err)
	}
	return &remoteHostRegistrationOutput{CacheControl: "no-store", Body: result}, nil
}

func (routes remoteHostRoutes) cancelRegistration(ctx context.Context,
	input *remoteHostRegistrationCancelInput,
) (*struct{}, error) {
	operator, ok := routes.operator.(remoteHostRegistrationOperator)
	if !ok {
		return nil, huma.Error503ServiceUnavailable("Remote Agent registration is unavailable")
	}
	if err := operator.CancelRemoteHostRegistration(ctx, input.ID, input.RegistrationID); err != nil {
		return nil, normalizeProjectError(err)
	}
	return nil, nil
}

func (routes remoteHostRoutes) mutation(
	response idempotency.IdempotencyResponse,
	err error,
) (*serviceMutationOutput, error) {
	if err != nil {
		return nil, normalizeProjectError(err)
	}
	return routes.server.serviceMutationResponse(response), nil
}
