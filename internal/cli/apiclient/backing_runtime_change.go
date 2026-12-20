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

const backingRuntimeChangePath = "/api/v1/backing-services/"

func (c *Client) ReviewBackingPostgresRuntimeChange(ctx context.Context, projectID string,
	input apiTypes.BackingPostgresRuntimeChangeReviewRequest,
) (apiTypes.BackingPostgresRuntimeChangeReview, error) {
	var review apiTypes.BackingPostgresRuntimeChangeReview
	if ids.Validate(ids.KindProject, projectID) != nil {
		return review, errs.New(errs.KindValidationFailed, "invalid Backing Service project ID")
	}
	path := backingRuntimeChangePath + projectID + "/runtime-changes/review"
	client, err := c.generatedHumanClient()
	if err != nil {
		return review, err
	}
	response, err := client.BackingServiceRuntimeChangeReviewWithResponse(ctx, projectID,
		generated.BackingServiceRuntimeChangeReviewJSONRequestBody{
			Maintenance: input.Maintenance, Image: input.Image, Cpus: input.CPUs, Memory: input.Memory, Command: input.Command,
			AdditionalVolumes:        backingAdditionalVolumeSettings(input.AdditionalVolumes),
			ShmSizeMib:               optionalBackingRuntimeChangeInt64(input.ShmSizeMiB),
			HealthIntervalSeconds:    optionalBackingRuntimeChangeInt64(input.HealthIntervalSeconds),
			HealthTimeoutSeconds:     optionalBackingRuntimeChangeInt64(input.HealthTimeoutSeconds),
			HealthStartPeriodSeconds: optionalBackingRuntimeChangeInt64(input.HealthStartPeriodSeconds),
			HealthRetries:            optionalBackingRuntimeChangeInt64(input.HealthRetries),
			Parameters:               input.Parameters, ConfigFile: input.ConfigFile,
		})
	if err != nil {
		return review, generatedCallError(ctx, http.MethodPost, path, err)
	}
	if err := generatedResponseError(http.MethodPost, path, response.HTTPResponse, response.Body, http.StatusOK); err != nil {
		return review, err
	}
	if err := decodeSingleJSON(http.MethodPost, path, bytes.NewReader(response.Body), &review); err != nil {
		return apiTypes.BackingPostgresRuntimeChangeReview{}, err
	}
	return review, nil
}

func (c *Client) ApplyBackingPostgresRuntimeChange(ctx context.Context, projectID, key string,
	input apiTypes.BackingPostgresRuntimeChangeApplyRequest,
) (apiTypes.TaskAccepted, error) {
	var accepted apiTypes.TaskAccepted
	if ids.Validate(ids.KindProject, projectID) != nil {
		return accepted, errs.New(errs.KindValidationFailed, "invalid Backing Service project ID")
	}
	if key == "" {
		key = ids.NewULID()
	}
	if !idempotencyKeyPattern.MatchString(key) {
		return accepted, errs.New(errs.KindValidationFailed, "invalid PostgreSQL runtime change idempotency key")
	}
	path := backingRuntimeChangePath + projectID + "/runtime-changes"
	client, err := c.generatedHumanClient()
	if err != nil {
		return accepted, err
	}
	response, err := client.BackingServiceRuntimeChangeApplyWithResponse(ctx, projectID,
		&generated.BackingServiceRuntimeChangeApplyParams{IdempotencyKey: key},
		generated.BackingServiceRuntimeChangeApplyJSONRequestBody{
			ReviewId: input.ReviewID, ApprovalSha256: input.ApprovalSHA256, After: optionalServiceStrings(input.After),
			Maintenance: input.Maintenance, Image: input.Image, Cpus: input.CPUs, Memory: input.Memory, Command: input.Command,
			AdditionalVolumes:        backingAdditionalVolumeSettings(input.AdditionalVolumes),
			ShmSizeMib:               optionalBackingRuntimeChangeInt64(input.ShmSizeMiB),
			HealthIntervalSeconds:    optionalBackingRuntimeChangeInt64(input.HealthIntervalSeconds),
			HealthTimeoutSeconds:     optionalBackingRuntimeChangeInt64(input.HealthTimeoutSeconds),
			HealthStartPeriodSeconds: optionalBackingRuntimeChangeInt64(input.HealthStartPeriodSeconds),
			HealthRetries:            optionalBackingRuntimeChangeInt64(input.HealthRetries),
			Parameters:               input.Parameters, ConfigFile: input.ConfigFile,
		})
	if err != nil {
		return accepted, generatedCallError(ctx, http.MethodPost, path, err)
	}
	if err := generatedResponseError(http.MethodPost, path, response.HTTPResponse, response.Body, http.StatusAccepted); err != nil {
		return accepted, err
	}
	return generatedTaskAccepted(http.MethodPost, path, response.Body, response.JSON202)
}

func optionalBackingRuntimeChangeInt64(value *int) *int64 {
	if value == nil {
		return nil
	}
	converted := int64(*value)
	return &converted
}
