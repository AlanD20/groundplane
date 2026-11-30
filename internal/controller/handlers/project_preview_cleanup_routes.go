package handlers

import (
	"context"
	"net/http"

	idempotencyrecord "github.com/AlanD20/groundplane/internal/infra/etcd/idempotency"
	api "github.com/AlanD20/groundplane/pkg/api"
	"github.com/danielgtaylor/huma/v2"
)

type ProjectPreviewCleanupOperator interface {
	ReviewProjectPreviewCleanupRetry(
		context.Context,
		string,
		api.ProjectPreviewSelector,
		int64,
	) (api.ProjectPreviewCleanupReview, error)
	RetryProjectPreviewCleanup(
		context.Context,
		string,
		api.ProjectPreviewSelector,
		int64,
		api.ProjectPreviewCleanupRetryRequest,
		string,
	) (idempotencyrecord.IdempotencyResponse, error)
}

type ProjectPreviewCleanupReviewInput struct {
	ProjectPreviewSourceInput
	GitRevisionHeader
}

type projectPreviewCleanupReviewOutput struct {
	ETag string `header:"ETag"`
	Body api.ProjectPreviewCleanupReview
}

type projectPreviewCleanupRetryInput struct {
	ProjectPreviewCleanupReviewInput
	GitWriteHeaders
	Body api.ProjectPreviewCleanupRetryRequest
}

func (routes projectPreviewRoutes) registerCleanupRetry(path string) {
	huma.Register(routes.server.API, previewOperation(
		"project-preview.review-cleanup-retry",
		http.MethodGet,
		path,
		"Review replacement of a settled preview cleanup",
	), routes.reviewCleanupRetry)
	huma.Register(
		routes.server.API,
		gitMutation[api.ProjectPreviewCleanupRetryReceipt](routes.server, previewOperation(
			"project-preview.retry-cleanup",
			http.MethodPost,
			path,
			"Retry the exact reviewed preview cleanup",
		), http.StatusOK, "ProjectPreviewCleanupRetryReceipt"),
		routes.retryCleanup,
	)
	routes.server.setRoutePolicy("POST /api/v1"+path, routePolicy{body: jsonBody})
}

func (routes projectPreviewRoutes) reviewCleanupRetry(
	ctx context.Context, input *ProjectPreviewCleanupReviewInput,
) (*projectPreviewCleanupReviewOutput, error) {
	if routes.operator == nil {
		return nil, previewUnavailable()
	}
	revision, err := gitWriteRevision(input.IfMatch, false)
	if err != nil {
		return nil, normalizeProjectError(err)
	}
	review, err := routes.operator.ReviewProjectPreviewCleanupRetry(
		ctx,
		input.ID,
		input.selector(),
		revision,
	)
	if err != nil {
		return nil, normalizeProjectError(err)
	}
	return &projectPreviewCleanupReviewOutput{ETag: gitETag(review.Revision), Body: review}, nil
}

func (routes projectPreviewRoutes) retryCleanup(
	ctx context.Context, input *projectPreviewCleanupRetryInput,
) (*serviceMutationOutput, error) {
	if routes.operator == nil {
		return nil, previewUnavailable()
	}
	revision, err := gitWriteRevision(input.IfMatch, false)
	if err != nil {
		return nil, normalizeProjectError(err)
	}
	return routes.mutation(
		routes.operator.RetryProjectPreviewCleanup(
			ctx,
			input.ID,
			input.selector(),
			revision,
			input.Body,
			input.Key,
		),
	)
}
