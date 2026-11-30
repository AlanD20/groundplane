package apiclient

import (
	"bytes"
	"context"
	"net/http"

	"github.com/AlanD20/groundplane/internal/cli/apiclient/generated"
	apiTypes "github.com/AlanD20/groundplane/pkg/api"
)

func (c *Client) ReviewGitGroupRun(
	ctx context.Context, environmentID, groupID string, input apiTypes.GitGroupRunSelection,
) (apiTypes.GitGroupRunReview, error) {
	client, err := c.generatedHumanClient()
	if err != nil {
		return apiTypes.GitGroupRunReview{}, err
	}
	body, err := gitRequestBody(input)
	if err != nil {
		return apiTypes.GitGroupRunReview{}, err
	}
	defer clear(body)
	path := gitGroupPath(environmentID, groupID) + "/review"
	response, err := client.GitGroupRunReviewWithBodyWithResponse(
		ctx, environmentID, groupID, "application/json", bytes.NewReader(body),
	)
	if err != nil {
		return apiTypes.GitGroupRunReview{}, generatedCallError(ctx, http.MethodPost, path, err)
	}
	return decodeGitResponse[apiTypes.GitGroupRunReview](
		http.MethodPost,
		path,
		response.HTTPResponse,
		response.Body,
		http.StatusOK,
	)
}

func (c *Client) StartGitGroupRun(
	ctx context.Context, environmentID, groupID string, input apiTypes.GitGroupRunStart, key string,
) (apiTypes.GitGroupRunAccepted, error) {
	key, err := gitIdempotencyKey(key)
	if err != nil {
		return apiTypes.GitGroupRunAccepted{}, err
	}
	client, err := c.generatedHumanClient()
	if err != nil {
		return apiTypes.GitGroupRunAccepted{}, err
	}
	body, err := gitRequestBody(input)
	if err != nil {
		return apiTypes.GitGroupRunAccepted{}, err
	}
	defer clear(body)
	path := gitGroupPath(environmentID, groupID)
	response, err := client.GitGroupRunStartWithBodyWithResponse(
		ctx, environmentID, groupID, &generated.GitGroupRunStartParams{IdempotencyKey: key},
		"application/json", bytes.NewReader(body),
	)
	if err != nil {
		return apiTypes.GitGroupRunAccepted{}, generatedCallError(ctx, http.MethodPost, path, err)
	}
	return decodeGitResponse[apiTypes.GitGroupRunAccepted](
		http.MethodPost, path, response.HTTPResponse, response.Body, http.StatusAccepted,
	)
}

func (c *Client) ShowGitGroupRun(
	ctx context.Context, environmentID, groupID, runID string,
) (apiTypes.GitGroupRunStatus, error) {
	client, err := c.generatedHumanClient()
	if err != nil {
		return apiTypes.GitGroupRunStatus{}, err
	}
	path := gitGroupPath(environmentID, groupID) + "/" + runID
	response, err := client.GitGroupRunShowWithResponse(ctx, environmentID, groupID, runID)
	if err != nil {
		return apiTypes.GitGroupRunStatus{}, generatedCallError(ctx, http.MethodGet, path, err)
	}
	return decodeGitResponse[apiTypes.GitGroupRunStatus](
		http.MethodGet,
		path,
		response.HTTPResponse,
		response.Body,
		http.StatusOK,
	)
}

func (c *Client) StopGitGroupRun(
	ctx context.Context, environmentID, groupID, runID, key string,
) (apiTypes.GitGroupRunStop, error) {
	key, err := gitIdempotencyKey(key)
	if err != nil {
		return apiTypes.GitGroupRunStop{}, err
	}
	client, err := c.generatedHumanClient()
	if err != nil {
		return apiTypes.GitGroupRunStop{}, err
	}
	path := gitGroupPath(environmentID, groupID) + "/" + runID + "/stop"
	response, err := client.GitGroupRunStopWithResponse(
		ctx, environmentID, groupID, runID, &generated.GitGroupRunStopParams{IdempotencyKey: key},
	)
	if err != nil {
		return apiTypes.GitGroupRunStop{}, generatedCallError(ctx, http.MethodPost, path, err)
	}
	return decodeGitResponse[apiTypes.GitGroupRunStop](
		http.MethodPost,
		path,
		response.HTTPResponse,
		response.Body,
		http.StatusOK,
	)
}

func gitGroupPath(environmentID, groupID string) string {
	return "/api/v1/environments/" + environmentID + "/release-groups/" + groupID + "/git-runs"
}
