package apiclient

import (
	"bytes"
	"context"
	"net/http"
	"strconv"

	"github.com/AlanD20/groundplane/internal/cli/apiclient/generated"
	api "github.com/AlanD20/groundplane/pkg/api"
)

func (c *Client) ProjectPreviewPolicy(
	ctx context.Context,
	project string,
) (api.ProjectPreviewPolicyState, error) {
	client, err := c.generatedHumanClient()
	if err != nil {
		return api.ProjectPreviewPolicyState{}, err
	}
	path := previewPolicyPath(project)
	response, err := client.ProjectPreviewPolicyWithResponse(ctx, project)
	if err != nil {
		return api.ProjectPreviewPolicyState{}, generatedCallError(ctx, http.MethodGet, path, err)
	}
	return decodeGitResponse[api.ProjectPreviewPolicyState](
		http.MethodGet, path, response.HTTPResponse, response.Body, http.StatusOK,
	)
}

func (c *Client) ReviewProjectPreviewPolicy(
	ctx context.Context, project, ifMatch string, input api.ProjectPreviewPolicyDraft,
) (api.ProjectPreviewPolicyReview, error) {
	if ifMatch == "" {
		current, err := c.ProjectPreviewPolicy(ctx, project)
		if err != nil {
			return api.ProjectPreviewPolicyReview{}, err
		}
		ifMatch = strconv.Quote(strconv.FormatInt(current.Revision, 10))
	}
	client, err := c.generatedHumanClient()
	if err != nil {
		return api.ProjectPreviewPolicyReview{}, err
	}
	body, err := gitRequestBody(input)
	if err != nil {
		return api.ProjectPreviewPolicyReview{}, err
	}
	path := previewPolicyPath(project) + "/review"
	response, err := client.ProjectPreviewReviewWithBodyWithResponse(
		ctx, project, &generated.ProjectPreviewReviewParams{IfMatch: ifMatch},
		"application/json", bytes.NewReader(body),
	)
	if err != nil {
		return api.ProjectPreviewPolicyReview{}, generatedCallError(ctx, http.MethodPost, path, err)
	}
	return decodeGitResponse[api.ProjectPreviewPolicyReview](
		http.MethodPost, path, response.HTTPResponse, response.Body, http.StatusOK,
	)
}

func (c *Client) ApplyProjectPreviewPolicy(
	ctx context.Context, project, ifMatch, key string, input api.ProjectPreviewPolicyApply,
) (api.ProjectPreviewPolicyState, error) {
	client, err := c.generatedHumanClient()
	if err != nil {
		return api.ProjectPreviewPolicyState{}, err
	}
	key, err = gitIdempotencyKey(key)
	if err != nil {
		return api.ProjectPreviewPolicyState{}, err
	}
	body, err := gitRequestBody(input)
	if err != nil {
		return api.ProjectPreviewPolicyState{}, err
	}
	path := previewPolicyPath(project)
	response, err := client.ProjectPreviewApplyWithBodyWithResponse(
		ctx, project, &generated.ProjectPreviewApplyParams{IfMatch: ifMatch, IdempotencyKey: key},
		"application/json", bytes.NewReader(body),
	)
	if err != nil {
		return api.ProjectPreviewPolicyState{}, generatedCallError(ctx, http.MethodPut, path, err)
	}
	return decodeGitResponse[api.ProjectPreviewPolicyState](
		http.MethodPut, path, response.HTTPResponse, response.Body, http.StatusOK,
	)
}

func (c *Client) DisableProjectPreviewPolicy(
	ctx context.Context, project, ifMatch, key string,
) (api.ProjectPreviewPolicyState, error) {
	client, err := c.generatedHumanClient()
	if err != nil {
		return api.ProjectPreviewPolicyState{}, err
	}
	key, err = gitIdempotencyKey(key)
	if err != nil {
		return api.ProjectPreviewPolicyState{}, err
	}
	path := previewPolicyPath(project)
	response, err := client.ProjectPreviewDisableWithResponse(
		ctx, project, &generated.ProjectPreviewDisableParams{IfMatch: ifMatch, IdempotencyKey: key},
	)
	if err != nil {
		return api.ProjectPreviewPolicyState{}, generatedCallError(
			ctx,
			http.MethodDelete,
			path,
			err,
		)
	}
	return decodeGitResponse[api.ProjectPreviewPolicyState](
		http.MethodDelete, path, response.HTTPResponse, response.Body, http.StatusOK,
	)
}

func (c *Client) ProjectPreviewStatus(
	ctx context.Context, project string, input api.ProjectPreviewSelector,
) (api.ProjectPreviewStatus, error) {
	client, err := c.generatedHumanClient()
	if err != nil {
		return api.ProjectPreviewStatus{}, err
	}
	path := "/api/v1/projects/" + project + "/preview/pull-requests/" + strconv.FormatInt(
		input.PullRequestNumber,
		10,
	)
	response, err := client.ProjectPreviewStatusWithResponse(ctx, project, input.PullRequestNumber,
		&generated.ProjectPreviewStatusParams{
			ConnectionScopeKind: generated.ProjectPreviewStatusParamsConnectionScopeKind(
				input.ConnectionScopeKind,
			),
			ConnectionId: input.ConnectionID, InstallationId: input.InstallationID, RepositoryId: input.RepositoryID,
		},
	)
	if err != nil {
		return api.ProjectPreviewStatus{}, generatedCallError(ctx, http.MethodGet, path, err)
	}
	return decodeGitResponse[api.ProjectPreviewStatus](
		http.MethodGet, path, response.HTTPResponse, response.Body, http.StatusOK,
	)
}

func previewPolicyPath(project string) string {
	return "/api/v1/projects/" + project + "/preview/policy"
}
