package apiclient

import (
	"bytes"
	"context"
	"net/http"
	"strconv"

	"github.com/AlanD20/groundplane/internal/cli/apiclient/generated"
	api "github.com/AlanD20/groundplane/pkg/api"
)

func previewCleanupPath(project string, pullRequest int64) string {
	return "/api/v1/projects/" + project + "/preview/pull-requests/" + strconv.FormatInt(
		pullRequest,
		10,
	) + "/cleanup-retry"
}

func (client *Client) ReviewProjectPreviewCleanupRetry(ctx context.Context, project string,
	input api.ProjectPreviewSelector, ifMatch string,
) (api.ProjectPreviewCleanupReview, error) {
	var empty api.ProjectPreviewCleanupReview
	wire, err := client.generatedHumanClient()
	if err != nil {
		return empty, err
	}
	path := previewCleanupPath(project, input.PullRequestNumber)
	response, err := wire.ProjectPreviewReviewCleanupRetryWithResponse(
		ctx,
		project,
		input.PullRequestNumber,
		&generated.ProjectPreviewReviewCleanupRetryParams{
			ConnectionScopeKind: generated.ProjectPreviewReviewCleanupRetryParamsConnectionScopeKind(
				input.ConnectionScopeKind,
			),
			ConnectionId: input.ConnectionID, InstallationId: input.InstallationID, RepositoryId: input.RepositoryID,
			IfMatch: ifMatch,
		},
	)
	if err != nil {
		return empty, generatedCallError(ctx, http.MethodGet, path, err)
	}
	return decodeGitResponse[api.ProjectPreviewCleanupReview](
		http.MethodGet, path, response.HTTPResponse, response.Body, http.StatusOK,
	)
}

func (client *Client) RetryProjectPreviewCleanup(
	ctx context.Context,
	project string,
	source api.ProjectPreviewSelector,
	ifMatch, key string,
	input api.ProjectPreviewCleanupRetryRequest,
) (api.ProjectPreviewCleanupRetryReceipt, error) {
	var empty api.ProjectPreviewCleanupRetryReceipt
	wire, err := client.generatedHumanClient()
	if err != nil {
		return empty, err
	}
	key, err = gitIdempotencyKey(key)
	if err != nil {
		return empty, err
	}
	body, err := gitRequestBody(input)
	if err != nil {
		return empty, err
	}
	path := previewCleanupPath(project, source.PullRequestNumber)
	response, err := wire.ProjectPreviewRetryCleanupWithBodyWithResponse(
		ctx,
		project,
		source.PullRequestNumber,
		&generated.ProjectPreviewRetryCleanupParams{
			ConnectionScopeKind: generated.ProjectPreviewRetryCleanupParamsConnectionScopeKind(
				source.ConnectionScopeKind,
			),
			ConnectionId: source.ConnectionID, InstallationId: source.InstallationID, RepositoryId: source.RepositoryID,
			IfMatch: ifMatch, IdempotencyKey: key,
		},
		"application/json",
		bytes.NewReader(body),
	)
	if err != nil {
		return empty, generatedCallError(ctx, http.MethodPost, path, err)
	}
	return decodeGitResponse[api.ProjectPreviewCleanupRetryReceipt](
		http.MethodPost, path, response.HTTPResponse, response.Body, http.StatusOK,
	)
}
