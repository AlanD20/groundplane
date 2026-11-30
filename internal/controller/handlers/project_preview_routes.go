package handlers

import (
	"context"
	"net/http"

	idempotencyrecord "github.com/AlanD20/groundplane/internal/infra/etcd/idempotency"
	api "github.com/AlanD20/groundplane/pkg/api"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/danielgtaylor/huma/v2"
)

// ProjectPreviewOperator owns Project scope resolution, review validation, and
// replay. Status implementations must resolve the complete selector in the
// Project's own history, including after disablement.
type ProjectPreviewOperator interface {
	ProjectPreviewCleanupOperator
	ProjectPreviewPolicy(context.Context, string) (api.ProjectPreviewPolicyState, error)
	ReviewProjectPreviewPolicy(
		context.Context,
		string,
		int64,
		api.ProjectPreviewPolicyDraft,
	) (api.ProjectPreviewPolicyReview, error)
	ApplyProjectPreviewPolicy(
		context.Context,
		string,
		int64,
		api.ProjectPreviewPolicyApply,
		string,
	) (idempotencyrecord.IdempotencyResponse, error)
	DisableProjectPreviewPolicy(
		context.Context,
		string,
		int64,
		string,
	) (idempotencyrecord.IdempotencyResponse, error)
	ProjectPreviewStatus(
		context.Context,
		string,
		api.ProjectPreviewSelector,
	) (api.ProjectPreviewStatus, error)
}

type ProjectPreviewPath struct {
	ID string `path:"id" pattern:"^prj_[0-9A-HJKMNP-TV-Z]{26}$"`
}

type previewPolicyOutput struct {
	ETag string `header:"ETag"`
	Body api.ProjectPreviewPolicyState
}

type previewReviewInput struct {
	ProjectPreviewPath
	GitRevisionHeader
	Body api.ProjectPreviewPolicyDraft
}

type previewReviewOutput struct {
	ETag string `header:"ETag"`
	Body api.ProjectPreviewPolicyReview
}

type PreviewPolicyWriteInput struct {
	ProjectPreviewPath
	GitRevisionHeader
	GitWriteHeaders
}

type previewApplyInput struct {
	PreviewPolicyWriteInput
	Body api.ProjectPreviewPolicyApply
}

type ProjectPreviewSourceInput struct {
	ProjectPreviewPath
	Number              int64  `path:"number" minimum:"1"`
	ConnectionScopeKind string `                          query:"connection_scope_kind" required:"true" enum:"tenant,project"`
	ConnectionID        string `                          query:"connection_id"         required:"true"                       pattern:"^ghc_[0-9A-HJKMNP-TV-Z]{26}$"`
	InstallationID      int64  `              minimum:"1" query:"installation_id"       required:"true"`
	RepositoryID        int64  `              minimum:"1" query:"repository_id"         required:"true"`
}

func (input ProjectPreviewSourceInput) selector() api.ProjectPreviewSelector {
	return api.ProjectPreviewSelector{
		ConnectionScopeKind: input.ConnectionScopeKind, ConnectionID: input.ConnectionID,
		InstallationID: input.InstallationID, RepositoryID: input.RepositoryID, PullRequestNumber: input.Number,
	}
}

type previewStatusOutput struct {
	Body api.ProjectPreviewStatus
}

type projectPreviewRoutes struct {
	server   *Server
	operator ProjectPreviewOperator
}

func (server *Server) registerProjectPreview(operator ProjectPreviewOperator) {
	routes := projectPreviewRoutes{server: server, operator: operator}
	const root = "/projects/{id}/preview"
	const policy = root + "/policy"
	huma.Register(server.API, previewOperation(
		"project-preview.policy",
		http.MethodGet,
		policy,
		"Show the Project's pull-request preview policy",
	), routes.policy)
	huma.Register(server.API, previewOperation(
		"project-preview.review",
		http.MethodPost,
		policy+"/review",
		"Review a proposed preview policy without saving it",
	), routes.review)
	huma.Register(server.API, gitMutation[api.ProjectPreviewPolicyState](server, previewOperation(
		"project-preview.apply", http.MethodPut, policy, "Apply the exact reviewed preview policy",
	), http.StatusOK, "ProjectPreviewPolicyState"), routes.apply)
	disable := previewOperation(
		"project-preview.disable",
		http.MethodDelete,
		policy,
		"Disable new pull-request preview effects",
	)
	disable.Middlewares = huma.Middlewares{
		server.rejectTaskMutationBody,
		server.rejectTaskMutationQuery,
	}
	huma.Register(server.API, gitMutation[api.ProjectPreviewPolicyState](
		server, disable, http.StatusOK, "ProjectPreviewPolicyState",
	), routes.disable)
	huma.Register(server.API, previewOperation(
		"project-preview.status",
		http.MethodGet,
		root+"/pull-requests/{number}",
		"Show status for a scoped pull-request preview",
	), routes.status)
	routes.registerCleanupRetry(root + "/pull-requests/{number}/cleanup-retry")
	server.setRoutePolicy("POST /api/v1"+policy+"/review", routePolicy{body: jsonBody})
	server.setRoutePolicy("PUT /api/v1"+policy, routePolicy{body: jsonBody})
}

func previewOperation(id, method, path, summary string) huma.Operation {
	return huma.Operation{
		OperationID: id,
		Method:      method,
		Path:        path,
		Summary:     summary,
		Tags:        []string{"Project Previews"},
	}
}

func (routes projectPreviewRoutes) policy(
	ctx context.Context,
	input *ProjectPreviewPath,
) (*previewPolicyOutput, error) {
	if routes.operator == nil {
		return nil, previewUnavailable()
	}
	state, err := routes.operator.ProjectPreviewPolicy(ctx, input.ID)
	if err != nil {
		return nil, normalizeProjectError(err)
	}
	return &previewPolicyOutput{ETag: gitETag(state.Revision), Body: state}, nil
}

func (routes projectPreviewRoutes) review(
	ctx context.Context,
	input *previewReviewInput,
) (*previewReviewOutput, error) {
	if routes.operator == nil {
		return nil, previewUnavailable()
	}
	revision, err := gitWriteRevision(input.IfMatch, true)
	if err != nil {
		return nil, normalizeProjectError(err)
	}
	review, err := routes.operator.ReviewProjectPreviewPolicy(ctx, input.ID, revision, input.Body)
	if err != nil {
		return nil, normalizeProjectError(err)
	}
	return &previewReviewOutput{ETag: gitETag(review.Revision), Body: review}, nil
}

func (routes projectPreviewRoutes) apply(
	ctx context.Context,
	input *previewApplyInput,
) (*serviceMutationOutput, error) {
	if routes.operator == nil {
		return nil, previewUnavailable()
	}
	revision, err := gitWriteRevision(input.IfMatch, true)
	if err != nil {
		return nil, normalizeProjectError(err)
	}
	return routes.mutation(
		routes.operator.ApplyProjectPreviewPolicy(ctx, input.ID, revision, input.Body, input.Key),
	)
}

func (routes projectPreviewRoutes) disable(
	ctx context.Context, input *PreviewPolicyWriteInput,
) (*serviceMutationOutput, error) {
	if routes.operator == nil {
		return nil, previewUnavailable()
	}
	revision, err := gitWriteRevision(input.IfMatch, false)
	if err != nil {
		return nil, normalizeProjectError(err)
	}
	return routes.mutation(
		routes.operator.DisableProjectPreviewPolicy(ctx, input.ID, revision, input.Key),
	)
}

func (routes projectPreviewRoutes) mutation(
	response idempotencyrecord.IdempotencyResponse, err error,
) (*serviceMutationOutput, error) {
	if err != nil {
		return nil, normalizeProjectError(err)
	}
	return routes.server.serviceMutationResponse(response), nil
}

func (routes projectPreviewRoutes) status(
	ctx context.Context,
	input *ProjectPreviewSourceInput,
) (*previewStatusOutput, error) {
	if routes.operator == nil {
		return nil, previewUnavailable()
	}
	status, err := routes.operator.ProjectPreviewStatus(ctx, input.ID, input.selector())
	if err != nil {
		return nil, normalizeProjectError(err)
	}
	if status.Tasks == nil {
		status.Tasks = []api.ProjectPreviewTask{}
	}
	return &previewStatusOutput{Body: status}, nil
}

func previewUnavailable() error {
	return errs.New(errs.KindRequestUnavailable, "Project previews are unavailable")
}
