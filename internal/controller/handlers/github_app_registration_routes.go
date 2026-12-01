package handlers

import (
	"context"
	"net/http"
	"net/url"
	"slices"
	"strings"

	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	api "github.com/AlanD20/groundplane/pkg/api"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/danielgtaylor/huma/v2"
)

type GitHubAppRegistrationOperator interface {
	AllowsBrowserRequest(origin, host, fetchSite string) bool
	BrowserOrigins() []string
	Begin(
		context.Context,
		api.GitHubAppRegistrationBeginRequest,
		string,
		string,
	) (api.GitHubAppRegistrationLaunch, error)
	Status(context.Context, api.GitHubConnectionScope, string) (api.GitHubAppRegistration, error)
	CheckInstallations(
		context.Context,
		api.GitHubConnectionScope,
		string,
		keyvalue.PageRequest,
	) (api.GitHubAppRegistrationInstallations, error)
	Connect(
		context.Context,
		api.GitHubConnectionScope,
		string,
		api.GitHubAppRegistrationConnectRequest,
		string,
	) (api.GitHubConnection, error)
	Cancel(context.Context, api.GitHubConnectionScope, string, string) error
	BrowserLaunch(http.ResponseWriter, *http.Request)
	BrowserReturn(http.ResponseWriter, *http.Request)
}

const githubAppRegistrationsPath = "/github-app-registrations"
const githubAppRegistrationPath = githubAppRegistrationsPath + "/{id}"

type githubAppRegistrationRoutes struct {
	server   *Server
	operator GitHubAppRegistrationOperator
}

type githubAppRegistrationBeginInput struct {
	GitWriteHeaders
	Body api.GitHubAppRegistrationBeginRequest
}

type GitHubAppRegistrationPathInput struct {
	GithubScopeQuery
	ID string `path:"id" pattern:"^ghr_[0-9A-HJKMNP-TV-Z]{26}$"`
}

type githubAppRegistrationInstallationsInput struct {
	GitHubAppRegistrationPathInput
	Limit  int    `query:"limit" minimum:"1" maximum:"100"`
	Cursor string `query:"cursor" maxLength:"4096"`
}

type GitHubAppRegistrationCancelInput struct {
	GitHubAppRegistrationPathInput
	GitWriteHeaders
}

type githubAppRegistrationConnectInput struct {
	GitHubAppRegistrationCancelInput
	Body api.GitHubAppRegistrationConnectRequest
}

type githubAppRegistrationOutput[T any] struct {
	CacheControl string `header:"Cache-Control"`
	Body         T
}

func (s *Server) registerGitHubAppRegistration(operator GitHubAppRegistrationOperator) {
	routes := githubAppRegistrationRoutes{s, operator}
	huma.Register(
		s.API,
		routes.operation("begin", http.MethodPost, githubAppRegistrationsPath, "Begin GitHub App registration", 201),
		routes.begin,
	)
	huma.Register(
		s.API,
		routes.operation("show", http.MethodGet, githubAppRegistrationPath, "Show a GitHub App registration", 200),
		routes.show,
	)
	huma.Register(
		s.API,
		routes.operation(
			"installations",
			http.MethodGet,
			githubAppRegistrationPath+"/installations",
			"Check GitHub App installations",
			200,
		),
		routes.installations,
	)
	huma.Register(
		s.API,
		routes.operation(
			"connect",
			http.MethodPost,
			githubAppRegistrationPath+"/connect",
			"Connect a verified GitHub App installation",
			201,
		),
		routes.connect,
	)
	huma.Register(
		s.API,
		routes.operation("cancel", http.MethodDelete, githubAppRegistrationPath, "Cancel local GitHub App setup", 204),
		routes.cancel,
	)
	s.setRoutePolicy("POST /api/v1"+githubAppRegistrationsPath, routePolicy{body: jsonBody})
	s.setRoutePolicy("POST /api/v1"+githubAppRegistrationPath+"/connect", routePolicy{body: jsonBody})
	if operator == nil {
		return
	}
	const launch = "/github/app-registration/launch"
	s.Mux.HandleFunc("GET "+launch, operator.BrowserLaunch)
	s.Mux.HandleFunc("POST "+launch, operator.BrowserLaunch)
	s.setRoutePolicy("POST "+launch, routePolicy{body: formBody})
	s.Mux.HandleFunc("GET /github/app-registration/return", routes.browserReturn)
}

func (routes githubAppRegistrationRoutes) operation(id, method, path, summary string, status int) huma.Operation {
	return huma.Operation{
		OperationID: "github-app-registration." + id, Method: method, Path: path, Summary: summary,
		Tags: []string{"Git Delivery"}, DefaultStatus: status, Errors: []int{http.StatusServiceUnavailable},
		Middlewares: huma.Middlewares{routes.admit},
	}
}

func (routes githubAppRegistrationRoutes) admit(ctx huma.Context, next func(huma.Context)) {
	if routes.operator == nil {
		_ = huma.WriteErr(
			routes.server.API,
			ctx,
			http.StatusServiceUnavailable,
			"GitHub App creation needs a configured private Console origin",
		)
		return
	}
	origin, fetchSite := ctx.Header("Origin"), ctx.Header("Sec-Fetch-Site")
	browserRejected := (origin != "" || fetchSite != "") &&
		!routes.operator.AllowsBrowserRequest(origin, ctx.Host(), fetchSite)
	if origin == "" && fetchSite != "" && !browserRejected {
		for _, approved := range routes.operator.BrowserOrigins() {
			parsed, err := url.Parse(approved)
			if err == nil && parsed.Host == ctx.Host() {
				origin = approved
				break
			}
		}
	}
	// An admitted Console may start the browser handoff at another approved
	// address. The launch token can only be redeemed at the selected address.
	requested := ""
	if ctx.Operation().OperationID == "github-app-registration.begin" {
		requested = ctx.Header("X-GP-Console-Origin")
	}
	if browserRejected ||
		(requested != "" && (origin == "" || !slices.Contains(routes.operator.BrowserOrigins(), requested))) {
		if fetchSite == "same-origin" {
			ctx.SetHeader("X-GP-Console-Origins", strings.Join(routes.operator.BrowserOrigins(), ","))
		}
		ctx.SetHeader("Cache-Control", "no-store")
		_ = huma.WriteErr(
			routes.server.API,
			ctx,
			http.StatusForbidden,
			"GitHub App setup requires the private Console origin",
		)
		return
	}
	if requested != "" {
		origin = requested
	}
	next(huma.WithValue(ctx, registrationOriginKey{}, origin))
}

type registrationOriginKey struct{}

func (routes githubAppRegistrationRoutes) begin(
	ctx context.Context, input *githubAppRegistrationBeginInput,
) (*githubAppRegistrationOutput[api.GitHubAppRegistrationLaunch], error) {
	if err := validateGitHubScope(input.Body.Scope); err != nil {
		return nil, err
	}
	origin, _ := ctx.Value(registrationOriginKey{}).(string)
	return registrationOutput(routes.operator.Begin(ctx, input.Body, origin, input.Key))
}

func (routes githubAppRegistrationRoutes) show(
	ctx context.Context, input *GitHubAppRegistrationPathInput,
) (*githubAppRegistrationOutput[api.GitHubAppRegistration], error) {
	scope, err := input.scope()
	if err != nil {
		return nil, err
	}
	return registrationOutput(routes.operator.Status(ctx, scope, input.ID))
}

func (routes githubAppRegistrationRoutes) installations(
	ctx context.Context, input *githubAppRegistrationInstallationsInput,
) (*githubAppRegistrationOutput[api.GitHubAppRegistrationInstallations], error) {
	scope, err := input.scope()
	if err != nil {
		return nil, err
	}
	return registrationOutput(
		routes.operator.CheckInstallations(
			ctx,
			scope,
			input.ID,
			keyvalue.PageRequest{Limit: input.Limit, Cursor: input.Cursor},
		),
	)
}

func (routes githubAppRegistrationRoutes) connect(
	ctx context.Context, input *githubAppRegistrationConnectInput,
) (*githubAppRegistrationOutput[api.GitHubConnection], error) {
	scope, err := input.scope()
	if err != nil {
		return nil, err
	}
	return registrationOutput(routes.operator.Connect(ctx, scope, input.ID, input.Body, input.Key))
}

func (routes githubAppRegistrationRoutes) cancel(
	ctx context.Context,
	input *GitHubAppRegistrationCancelInput,
) (*struct{}, error) {
	scope, err := input.scope()
	if err != nil {
		return nil, err
	}
	if err := routes.operator.Cancel(ctx, scope, input.ID, input.Key); err != nil {
		return nil, normalizeProjectError(err)
	}
	return &struct{}{}, nil
}

func registrationOutput[T any](value T, err error) (*githubAppRegistrationOutput[T], error) {
	if err != nil {
		return nil, normalizeProjectError(err)
	}
	return &githubAppRegistrationOutput[T]{CacheControl: "no-store", Body: value}, nil
}

func (routes githubAppRegistrationRoutes) browserReturn(w http.ResponseWriter, request *http.Request) {
	if request.URL.RawQuery == "" {
		routes.operator.BrowserReturn(w, request)
		return
	}
	// The provider return is a navigation but claims a durable exchange grant.
	// Gate that grant like a mutation even during native upgrade recovery.
	mutation := request.Clone(request.Context())
	mutation.Method = http.MethodPost
	if err := routes.server.admitHTTPMutation(mutation); err != nil {
		w.Header().Set("Cache-Control", "no-store")
		w.Header().Set("Referrer-Policy", "no-referrer")
		routes.server.writeProblem(
			w,
			errs.New(
				errs.KindRequestUnavailable,
				"GitHub App setup is temporarily paused. Reload this page when Groundplane is ready.",
			),
		)
		return
	}
	routes.operator.BrowserReturn(w, request)
}
