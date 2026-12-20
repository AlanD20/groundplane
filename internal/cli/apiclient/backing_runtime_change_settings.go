package apiclient

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"

	"github.com/AlanD20/groundplane/internal/cli/apiclient/generated"
	"github.com/AlanD20/groundplane/internal/common/ids"
	apiTypes "github.com/AlanD20/groundplane/pkg/api"
	"github.com/AlanD20/groundplane/pkg/errs"
)

func (c *Client) BackingPostgresRuntimeSettings(
	ctx context.Context,
	projectID string,
) (apiTypes.BackingPostgresRuntimeSettingsView, error) {
	var settings apiTypes.BackingPostgresRuntimeSettingsView
	if ids.Validate(ids.KindProject, projectID) != nil {
		return settings, errs.New(errs.KindValidationFailed, "invalid Backing Service project ID")
	}
	path := backingRuntimeChangePath + projectID + "/runtime-settings"
	client, err := c.generatedHumanClient()
	if err != nil {
		return settings, err
	}
	response, err := client.BackingServiceRuntimeSettingsGetWithResponse(ctx, projectID)
	if err != nil {
		return settings, generatedCallError(ctx, http.MethodGet, path, err)
	}
	if err := generatedResponseError(http.MethodGet, path, response.HTTPResponse, response.Body, http.StatusOK); err != nil {
		return settings, err
	}
	if err := decodeSingleJSON(http.MethodGet, path, bytes.NewReader(response.Body), &settings); err != nil {
		return apiTypes.BackingPostgresRuntimeSettingsView{}, err
	}
	return settings, nil
}

func (c *Client) SaveBackingPostgresRuntimeSettings(
	ctx context.Context,
	projectID, key string,
	input apiTypes.BackingPostgresRuntimeSettingsSaveRequest,
) (apiTypes.BackingPostgresRuntimeSettings, error) {
	var settings apiTypes.BackingPostgresRuntimeSettings
	if ids.Validate(ids.KindProject, projectID) != nil {
		return settings, errs.New(errs.KindValidationFailed, "invalid Backing Service project ID")
	}
	if key == "" {
		key = ids.NewULID()
	}
	if !idempotencyKeyPattern.MatchString(key) {
		return settings, errs.New(errs.KindValidationFailed, "invalid PostgreSQL runtime settings idempotency key")
	}
	path := backingRuntimeChangePath + projectID + "/runtime-settings"
	client, err := c.generatedHumanClient()
	if err != nil {
		return settings, err
	}
	body, err := json.Marshal(input)
	if err != nil {
		return settings, errs.Wrap(errs.KindValidationFailed, err)
	}
	response, err := client.BackingServiceRuntimeSettingsSaveWithBodyWithResponse(
		ctx,
		projectID,
		&generated.BackingServiceRuntimeSettingsSaveParams{
			IdempotencyKey: key,
		},
		"application/json",
		bytes.NewReader(body),
	)
	if err != nil {
		return settings, generatedCallError(ctx, http.MethodPut, path, err)
	}
	if err := generatedResponseError(http.MethodPut, path, response.HTTPResponse, response.Body, http.StatusOK); err != nil {
		return settings, err
	}
	if err := decodeSingleJSON(http.MethodPut, path, bytes.NewReader(response.Body), &settings); err != nil {
		return apiTypes.BackingPostgresRuntimeSettings{}, err
	}
	return settings, nil
}
