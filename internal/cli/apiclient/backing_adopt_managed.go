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

func backingAdoptManagedPath(projectID string) string {
	return "/api/v1/backing-services/" + projectID + "/postgres-managed-adoption"
}

func (c *Client) ReviewBackingPostgresManagedAdoption(ctx context.Context, projectID string,
) (apiTypes.BackingPostgresManagedAdoptionReview, error) {
	var review apiTypes.BackingPostgresManagedAdoptionReview
	if ids.Validate(ids.KindProject, projectID) != nil {
		return review, errs.New(errs.KindValidationFailed, "invalid Backing Service project ID")
	}
	path := backingAdoptManagedPath(projectID) + "/review"
	client, err := c.generatedHumanClient()
	if err != nil {
		return review, err
	}
	response, err := client.BackingServicePostgresManagedAdoptionReviewWithResponse(ctx, projectID)
	if err != nil {
		return review, generatedCallError(ctx, http.MethodPost, path, err)
	}
	if err := generatedResponseError(http.MethodPost, path, response.HTTPResponse, response.Body, http.StatusOK); err != nil {
		return review, err
	}
	if err := decodeSingleJSON(http.MethodPost, path, bytes.NewReader(response.Body), &review); err != nil {
		return apiTypes.BackingPostgresManagedAdoptionReview{}, err
	}
	return review, nil
}

func (c *Client) ApplyBackingPostgresManagedAdoption(ctx context.Context, projectID, key string,
	input apiTypes.BackingPostgresManagedAdoptionApplyRequest,
) (apiTypes.TaskAccepted, error) {
	var accepted apiTypes.TaskAccepted
	if ids.Validate(ids.KindProject, projectID) != nil {
		return accepted, errs.New(errs.KindValidationFailed, "invalid Backing Service project ID")
	}
	if key == "" {
		key = ids.NewULID()
	}
	if !idempotencyKeyPattern.MatchString(key) {
		return accepted, errs.New(errs.KindValidationFailed, "invalid Managed PostgreSQL adoption idempotency key")
	}
	path := backingAdoptManagedPath(projectID)
	client, err := c.generatedHumanClient()
	if err != nil {
		return accepted, err
	}
	response, err := client.BackingServicePostgresManagedAdoptionApplyWithResponse(ctx, projectID,
		&generated.BackingServicePostgresManagedAdoptionApplyParams{IdempotencyKey: key},
		generated.BackingServicePostgresManagedAdoptionApplyJSONRequestBody{
			ReviewId: input.ReviewID, ApprovalSha256: input.ApprovalSHA256, After: optionalServiceStrings(input.After),
		})
	if err != nil {
		return accepted, generatedCallError(ctx, http.MethodPost, path, err)
	}
	if err := generatedResponseError(http.MethodPost, path, response.HTTPResponse, response.Body, http.StatusAccepted); err != nil {
		return accepted, err
	}
	return generatedTaskAccepted(http.MethodPost, path, response.Body, response.JSON202)
}
