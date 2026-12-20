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

func (c *Client) ReviewBackingInstanceRestore(
	ctx context.Context,
	projectID string,
	input apiTypes.BackingInstanceRestoreReviewRequest,
) (apiTypes.BackingInstanceRestoreReview, error) {
	client, err := c.generatedHumanClient()
	if err != nil {
		return apiTypes.BackingInstanceRestoreReview{}, err
	}
	path := "/api/v1/backing-services/" + projectID + "/restores/review"
	response, err := client.BackingServiceRestoreReviewWithResponse(ctx, projectID,
		generated.BackingServiceRestoreReviewJSONRequestBody{
			RecoveryPointId: input.RecoveryPointID, Settings: backingRestoreSettings(input.Settings),
		})
	if err != nil {
		return apiTypes.BackingInstanceRestoreReview{}, generatedCallError(ctx, http.MethodPost, path, err)
	}
	if err := generatedResponseError(http.MethodPost, path, response.HTTPResponse, response.Body, http.StatusOK); err != nil {
		return apiTypes.BackingInstanceRestoreReview{}, err
	}
	var review apiTypes.BackingInstanceRestoreReview
	if err := decodeSingleJSON(http.MethodPost, path, bytes.NewReader(response.Body), &review); err != nil {
		return apiTypes.BackingInstanceRestoreReview{}, err
	}
	return review, nil
}

func (c *Client) ApplyBackingInstanceRestore(
	ctx context.Context,
	projectID, key string,
	input apiTypes.BackingInstanceRestoreApplyRequest,
) (apiTypes.TaskAccepted, error) {
	if key == "" {
		key = ids.NewULID()
	}
	if !idempotencyKeyPattern.MatchString(key) {
		return apiTypes.TaskAccepted{}, errs.New(
			errs.KindValidationFailed,
			"invalid Backing Service restore idempotency key",
		)
	}
	client, err := c.generatedHumanClient()
	if err != nil {
		return apiTypes.TaskAccepted{}, err
	}
	path := "/api/v1/backing-services/" + projectID + "/restores"
	response, err := client.BackingServiceRestoreApplyWithResponse(ctx, projectID,
		&generated.BackingServiceRestoreApplyParams{IdempotencyKey: key},
		generated.BackingServiceRestoreApplyJSONRequestBody{
			RecoveryPointId: input.RecoveryPointID, ReviewId: input.ReviewID,
			ApprovalSha256: input.ApprovalSHA256, After: optionalServiceStrings(input.After),
			Settings: backingRestoreSettings(input.Settings),
		})
	if err != nil {
		return apiTypes.TaskAccepted{}, generatedCallError(ctx, http.MethodPost, path, err)
	}
	if err := generatedResponseError(http.MethodPost, path, response.HTTPResponse, response.Body, http.StatusAccepted); err != nil {
		return apiTypes.TaskAccepted{}, err
	}
	return generatedTaskAccepted(http.MethodPost, path, response.Body, response.JSON202)
}

func backingRestoreSettings(
	settings *apiTypes.BackingPostgresRuntimeChangeSettings,
) *generated.BackingPostgresRuntimeChangeSettings {
	if settings == nil {
		return nil
	}
	return &generated.BackingPostgresRuntimeChangeSettings{
		Image: settings.Image, Cpus: settings.CPUs, Memory: settings.Memory, Command: settings.Command,
		AdditionalVolumes:        backingAdditionalVolumeSettings(settings.AdditionalVolumes),
		ShmSizeMib:               optionalBackingRuntimeChangeInt64(settings.ShmSizeMiB),
		HealthIntervalSeconds:    optionalBackingRuntimeChangeInt64(settings.HealthIntervalSeconds),
		HealthTimeoutSeconds:     optionalBackingRuntimeChangeInt64(settings.HealthTimeoutSeconds),
		HealthStartPeriodSeconds: optionalBackingRuntimeChangeInt64(settings.HealthStartPeriodSeconds),
		HealthRetries:            optionalBackingRuntimeChangeInt64(settings.HealthRetries),
		Parameters:               settings.Parameters, ConfigFile: settings.ConfigFile,
	}
}

func backingAdditionalVolumeSettings(
	settings *[]apiTypes.BackingPostgresAdditionalVolume,
) *[]generated.BackingPostgresAdditionalVolume {
	if settings == nil {
		return nil
	}
	mounts := make([]generated.BackingPostgresAdditionalVolume, 0, len(*settings))
	for _, mount := range *settings {
		mounts = append(mounts, generated.BackingPostgresAdditionalVolume{
			VolumeId: mount.VolumeID, Target: mount.Target, ReadOnly: mount.ReadOnly,
		})
	}
	return &mounts
}
