package handlers

import (
	"context"
	"net/http"

	"github.com/AlanD20/groundplane/pkg/api"
	"github.com/danielgtaylor/huma/v2"
)

type GitGroupRunOperator interface {
	Review(context.Context, string, string, api.GitGroupRunSelection) (api.GitGroupRunReview, error)
	Start(context.Context, string, string, api.GitGroupRunStart, string) (api.GitGroupRunAccepted, error)
	Show(context.Context, string, string, string) (api.GitGroupRunStatus, error)
	Stop(context.Context, string, string, string) (api.GitGroupRunStop, error)
}

const gitGroupRunsPath = "/environments/{environment_id}/release-groups/{id}/git-runs"

type GitGroupPath struct {
	EnvironmentID string `path:"environment_id" pattern:"^env_[0-9A-HJKMNP-TV-Z]{26}$"`
	ID            string `path:"id"             pattern:"^rg_[0-9A-HJKMNP-TV-Z]{26}$"`
}

type GitGroupRunPath struct {
	GitGroupPath
	Run string `path:"run" pattern:"^op_[0-9A-HJKMNP-TV-Z]{26}$"`
}

type gitGroupReviewInput struct {
	GitGroupPath
	Body api.GitGroupRunSelection
}

type gitGroupStartInput struct {
	GitGroupPath
	GitWriteHeaders
	Body api.GitGroupRunStart
}

type gitGroupStopInput struct {
	GitGroupRunPath
	GitWriteHeaders
}

type gitGroupOutput[T any] struct{ Body T }

type gitGroupRoutes struct {
	server   *Server
	operator GitGroupRunOperator
}

func (s *Server) registerGitGroupRuns(operator GitGroupRunOperator) {
	routes := gitGroupRoutes{server: s, operator: operator}
	review := gitGroupRunsPath + "/review"
	run := gitGroupRunsPath + "/{run}"
	huma.Register(s.API, routes.operation("git-group-run.review", http.MethodPost, review,
		"Review ordered Git sources for a Release Group", http.StatusOK), routes.review)
	huma.Register(s.API, routes.operation("git-group-run.start", http.MethodPost, gitGroupRunsPath,
		"Start a reviewed Git run for a Release Group", http.StatusAccepted), routes.start)
	huma.Register(s.API, routes.operation("git-group-run.show", http.MethodGet, run,
		"Show a Release Group Git run and its native Task", http.StatusOK), routes.show)
	huma.Register(s.API, routes.operation("git-group-run.stop", http.MethodPost, run+"/stop",
		"Stop Git preparation or identify the accepted native Release Group Task", http.StatusOK), routes.stop)
	s.setRoutePolicy("POST /api/v1"+review, routePolicy{body: jsonBody})
	s.setRoutePolicy("POST /api/v1"+gitGroupRunsPath, routePolicy{body: jsonBody})
}

func (routes gitGroupRoutes) operation(id, method, path, summary string, status int) huma.Operation {
	return huma.Operation{
		OperationID: id, Method: method, Path: path, Summary: summary, Tags: []string{"Git Delivery"},
		DefaultStatus: status, Errors: []int{http.StatusServiceUnavailable},
		Middlewares: huma.Middlewares{routes.requireOperator},
	}
}

func (routes gitGroupRoutes) requireOperator(ctx huma.Context, next func(huma.Context)) {
	if routes.operator == nil {
		_ = huma.WriteErr(
			routes.server.API,
			ctx,
			http.StatusServiceUnavailable,
			"Release Group Git delivery is unavailable",
		)
		return
	}
	next(ctx)
}

func (routes gitGroupRoutes) review(
	ctx context.Context, input *gitGroupReviewInput,
) (*gitGroupOutput[api.GitGroupRunReview], error) {
	return wrapGitGroup(routes.operator.Review(ctx, input.EnvironmentID, input.ID, input.Body))
}

func (routes gitGroupRoutes) start(
	ctx context.Context, input *gitGroupStartInput,
) (*gitGroupOutput[api.GitGroupRunAccepted], error) {
	return wrapGitGroup(routes.operator.Start(ctx, input.EnvironmentID, input.ID, input.Body, input.Key))
}

func (routes gitGroupRoutes) show(
	ctx context.Context, input *GitGroupRunPath,
) (*gitGroupOutput[api.GitGroupRunStatus], error) {
	return wrapGitGroup(routes.operator.Show(ctx, input.EnvironmentID, input.ID, input.Run))
}

func (routes gitGroupRoutes) stop(
	ctx context.Context, input *gitGroupStopInput,
) (*gitGroupOutput[api.GitGroupRunStop], error) {
	return wrapGitGroup(routes.operator.Stop(ctx, input.EnvironmentID, input.ID, input.Run))
}

func wrapGitGroup[T any](result T, err error) (*gitGroupOutput[T], error) {
	if err != nil {
		return nil, normalizeProjectError(err)
	}
	return &gitGroupOutput[T]{Body: result}, nil
}
