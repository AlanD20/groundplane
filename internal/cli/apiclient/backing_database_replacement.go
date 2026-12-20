package apiclient

import (
	"bytes"
	"context"
	"net/http"
	"strings"

	"github.com/AlanD20/groundplane/internal/cli/apiclient/generated"
	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/ids"
	apiTypes "github.com/AlanD20/groundplane/pkg/api"
	"github.com/AlanD20/groundplane/pkg/errs"
)

const backingDatabaseReplacementHTTPPath = "/api/v1" + change.DatabaseReplacementApplyRoute

func (c *Client) ReviewBackingDatabaseReplacement(ctx context.Context, projectID string,
	input apiTypes.BackingDatabaseReplacementReviewRequest,
) (apiTypes.BackingDatabaseReplacementReview, error) {
	var review apiTypes.BackingDatabaseReplacementReview
	path, err := backingDatabaseReplacementPath(projectID)
	if err != nil {
		return review, err
	}
	client, err := c.generatedHumanClient()
	if err != nil {
		return review, err
	}
	path += "/review"
	response, err := client.BackingServiceDatabaseReplacementReviewWithResponse(ctx, projectID,
		generated.BackingServiceDatabaseReplacementReviewJSONRequestBody{
			SourceEnvironmentId: input.SourceEnvironmentID, SourceId: input.SourceID, RecoveryPointId: input.RecoveryPointID,
		})
	if err != nil {
		return review, generatedCallError(ctx, http.MethodPost, path, err)
	}
	if err := generatedResponseError(http.MethodPost, path, response.HTTPResponse, response.Body, http.StatusOK); err != nil {
		return review, err
	}
	if err := decodeSingleJSON(http.MethodPost, path, bytes.NewReader(response.Body), &review); err != nil {
		return apiTypes.BackingDatabaseReplacementReview{}, err
	}
	return review, nil
}

func (c *Client) ApplyBackingDatabaseReplacement(ctx context.Context, projectID, key string,
	input apiTypes.BackingDatabaseReplacementApplyRequest,
) (apiTypes.TaskAccepted, error) {
	var accepted apiTypes.TaskAccepted
	path, err := backingDatabaseReplacementPath(projectID)
	if err != nil {
		return accepted, err
	}
	if key == "" {
		key = ids.NewULID()
	}
	if !idempotencyKeyPattern.MatchString(key) {
		return accepted, errs.New(
			errs.KindValidationFailed,
			"invalid Backing Service database replacement idempotency key",
		)
	}
	client, err := c.generatedHumanClient()
	if err != nil {
		return accepted, err
	}
	response, err := client.BackingServiceDatabaseReplacementApplyWithResponse(ctx, projectID,
		&generated.BackingServiceDatabaseReplacementApplyParams{IdempotencyKey: key},
		generated.BackingServiceDatabaseReplacementApplyJSONRequestBody{
			SourceEnvironmentId: input.SourceEnvironmentID, SourceId: input.SourceID, RecoveryPointId: input.RecoveryPointID,
			ReviewId: input.ReviewID, ApprovalSha256: input.ApprovalSHA256, ExclusionsId: input.ExclusionsID,
			ExclusionsSha256: input.ExclusionsSHA256, ConfirmExclusions: input.ConfirmExclusions, After: optionalServiceStrings(input.After),
		})
	if err != nil {
		return accepted, generatedCallError(ctx, http.MethodPost, path, err)
	}
	if err := generatedResponseError(http.MethodPost, path, response.HTTPResponse, response.Body, http.StatusAccepted); err != nil {
		return accepted, err
	}
	return generatedTaskAccepted(http.MethodPost, path, response.Body, response.JSON202)
}

func backingDatabaseReplacementPath(projectID string) (string, error) {
	if ids.Validate(ids.KindProject, projectID) != nil {
		return "", errs.New(errs.KindValidationFailed, "database replacement requires a valid Backing Project ID")
	}
	return strings.Replace(backingDatabaseReplacementHTTPPath, "{project_id}", projectID, 1), nil
}
