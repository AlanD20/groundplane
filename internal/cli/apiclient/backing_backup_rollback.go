package apiclient

import (
	"bytes"
	"context"
	"net/http"

	"github.com/AlanD20/groundplane/internal/cli/apiclient/generated"
	"github.com/AlanD20/groundplane/internal/common/ids"
	apiTypes "github.com/AlanD20/groundplane/pkg/api"
	"github.com/AlanD20/groundplane/pkg/errs"
)

func (c *Client) ReviewBackingPostgresRollback(
	ctx context.Context,
	projectID, restoreTaskID string,
	input apiTypes.BackingPostgresRollbackReviewRequest,
) (apiTypes.BackingPostgresRollbackReview, error) {
	client, err := c.generatedHumanClient()
	if err != nil {
		return apiTypes.BackingPostgresRollbackReview{}, err
	}
	path := "/api/v1/backing-services/" + projectID + "/restores/" + restoreTaskID + "/rollback/review"
	response, err := client.BackingServiceRestoreRollbackReviewWithResponse(
		ctx,
		projectID,
		restoreTaskID,
		generated.BackingServiceRestoreRollbackReviewJSONRequestBody{
			DiscardCandidateWrites: &input.DiscardCandidateWrites,
		},
	)
	if err != nil {
		return apiTypes.BackingPostgresRollbackReview{}, generatedCallError(ctx, http.MethodPost, path, err)
	}
	if err := generatedResponseError(http.MethodPost, path, response.HTTPResponse, response.Body, http.StatusOK); err != nil {
		return apiTypes.BackingPostgresRollbackReview{}, err
	}
	parsed := response.JSON200
	if parsed == nil {
		parsed = &generated.BackingPostgresRollbackReview{}
		if err := decodeSingleJSON(http.MethodPost, path, bytes.NewReader(response.Body), parsed); err != nil {
			return apiTypes.BackingPostgresRollbackReview{}, err
		}
	}
	return apiTypes.BackingPostgresRollbackReview{
		BackingProjectID: parsed.BackingProjectId, RestoreTaskID: parsed.RestoreTaskId,
		ReviewID: parsed.ReviewId, ApprovalSHA256: parsed.ApprovalSha256,
		ApplyAvailable:          parsed.ApplyAvailable,
		CandidateMayHaveWritten: parsed.CandidateMayHaveWritten, DiscardCandidateWrites: parsed.DiscardCandidateWrites,
		OriginalVolumeID: parsed.OriginalVolumeId, CandidateVolumeID: parsed.CandidateVolumeId,
		OriginalBlueprintID: parsed.OriginalBlueprintId,
	}, nil
}

func (c *Client) ApplyBackingPostgresRollback(
	ctx context.Context,
	projectID, restoreTaskID, key string,
	input apiTypes.BackingPostgresRollbackApplyRequest,
) (apiTypes.TaskAccepted, error) {
	if key == "" {
		key = ids.NewULID()
	}
	if !idempotencyKeyPattern.MatchString(key) {
		return apiTypes.TaskAccepted{}, errs.New(
			errs.KindValidationFailed,
			"invalid Backing Service rollback idempotency key",
		)
	}
	client, err := c.generatedHumanClient()
	if err != nil {
		return apiTypes.TaskAccepted{}, err
	}
	path := "/api/v1/backing-services/" + projectID + "/restores/" + restoreTaskID + "/rollback"
	response, err := client.BackingServiceRestoreRollbackApplyWithResponse(ctx, projectID, restoreTaskID,
		&generated.BackingServiceRestoreRollbackApplyParams{IdempotencyKey: key},
		generated.BackingServiceRestoreRollbackApplyJSONRequestBody{
			ReviewId: input.ReviewID, ApprovalSha256: input.ApprovalSHA256,
			DiscardCandidateWrites: input.DiscardCandidateWrites, After: optionalServiceStrings(input.After),
		})
	if err != nil {
		return apiTypes.TaskAccepted{}, generatedCallError(ctx, http.MethodPost, path, err)
	}
	if err := generatedResponseError(http.MethodPost, path, response.HTTPResponse, response.Body, http.StatusAccepted); err != nil {
		return apiTypes.TaskAccepted{}, err
	}
	return generatedTaskAccepted(http.MethodPost, path, response.Body, response.JSON202)
}
