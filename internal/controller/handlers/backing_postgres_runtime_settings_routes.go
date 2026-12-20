package handlers

import (
	"context"
	"encoding/json"
	"log/slog"
	"net/http"

	"github.com/AlanD20/groundplane/internal/controller/backingservices"
	apiTypes "github.com/AlanD20/groundplane/pkg/api"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/danielgtaylor/huma/v2"
)

type backingPostgresRuntimeSettingsSaveInput struct {
	ProjectID string `path:"project_id" pattern:"^prj_[0-9A-HJKMNP-TV-Z]{26}$"`
	Key       string `header:"Idempotency-Key" required:"true" minLength:"16" maxLength:"128" pattern:"^[A-Za-z0-9._:-]+$"`
	Body      apiTypes.BackingPostgresRuntimeSettingsSaveRequest
}

type backingPostgresRuntimeSettingsOutput struct {
	Body apiTypes.BackingPostgresRuntimeSettingsView
}

type backingPostgresRuntimeSettingsSaveOutput struct {
	Status      int
	ContentType string `header:"Content-Type"`
	Body        func(huma.Context)
}

func (routes backingPostgresRuntimeChangeRoutes) registerSettings() {
	s := routes.server
	const path = backingservices.BackingPostgresRuntimeSettingsRoute
	huma.Register(s.API, huma.Operation{
		OperationID: "backing-service.runtime-settings.get", Method: http.MethodGet, Path: path,
		Summary: "Show saved PostgreSQL runtime settings", Tags: []string{"Backing service"},
		Errors: []int{http.StatusConflict, http.StatusServiceUnavailable},
	}, routes.getSettings)

	schema := openAPISchema[apiTypes.BackingPostgresRuntimeSettings](
		s.API.OpenAPI().Components.Schemas, "BackingPostgresRuntimeSettings",
	)
	huma.Register(s.API, huma.Operation{
		OperationID: "backing-service.runtime-settings.save", Method: http.MethodPut, Path: path,
		Summary: "Save or discard PostgreSQL runtime settings", Tags: []string{"Backing service"},
		DefaultStatus: http.StatusOK,
		Errors:        []int{http.StatusConflict, http.StatusServiceUnavailable},
		Responses: map[string]*huma.Response{
			"200": {
				Description: http.StatusText(http.StatusOK),
				Content:     map[string]*huma.MediaType{"application/json": {Schema: schema}},
			},
		},
	}, routes.saveSettings)
	s.setRoutePolicy("PUT /api/v1"+path, routePolicy{
		body: jsonBody, validateJSON: validateBackingPostgresRuntimeSettingsJSON,
	})
}

func validateBackingPostgresRuntimeSettingsJSON(body []byte) error {
	var request apiTypes.BackingPostgresRuntimeSettingsSaveRequest
	return json.Unmarshal(body, &request)
}

func (routes backingPostgresRuntimeChangeRoutes) getSettings(
	ctx context.Context,
	input *backingServiceShowInput,
) (*backingPostgresRuntimeSettingsOutput, error) {
	if routes.operator == nil {
		return nil, errs.New(errs.KindRequestUnavailable, "PostgreSQL Backing Service runtime settings are unavailable")
	}
	saved, err := routes.operator.RuntimeSettings(ctx, input.ProjectID)
	if err != nil {
		return nil, normalizeProjectError(err)
	}
	body := apiTypes.BackingPostgresRuntimeSettingsView{
		BackingPostgresRuntimeSettings: apiTypes.BackingPostgresRuntimeSettings{Revision: saved.Revision},
	}
	if saved.Settings != nil {
		body.Settings = savedPostgresRuntimeSettings(*saved.Settings)
	}
	if saved.Current != nil {
		current := postgresRuntimeChangeConfig(*saved.Current)
		body.Current = &current
	}
	return &backingPostgresRuntimeSettingsOutput{Body: body}, nil
}

func (routes backingPostgresRuntimeChangeRoutes) saveSettings(
	ctx context.Context,
	input *backingPostgresRuntimeSettingsSaveInput,
) (*backingPostgresRuntimeSettingsSaveOutput, error) {
	if routes.operator == nil {
		return nil, errs.New(errs.KindRequestUnavailable, "PostgreSQL Backing Service runtime settings are unavailable")
	}
	var settings *backingservices.PostgresRuntimeChangeSettings
	if input.Body.Settings != nil {
		value := postgresRuntimeSettings(*input.Body.Settings)
		settings = &value
	}
	response, err := routes.operator.SaveRuntimeSettings(ctx, input.ProjectID, input.Key, input.Body.Revision, settings)
	if err != nil {
		return nil, normalizeProjectError(err)
	}
	return &backingPostgresRuntimeSettingsSaveOutput{
		Status: response.Status, ContentType: response.ContentKind,
		Body: func(ctx huma.Context) {
			ctx.SetStatus(response.Status)
			if _, err := ctx.BodyWriter().Write(response.Body); err != nil && routes.server.Logger != nil {
				routes.server.Logger.Error(
					"controller: write PostgreSQL runtime settings response",
					slog.Any("error", err),
				)
			}
		},
	}, nil
}

func savedPostgresRuntimeSettings(
	input backingservices.PostgresRuntimeChangeSettings,
) *apiTypes.BackingPostgresRuntimeChangeSettings {
	settings := &apiTypes.BackingPostgresRuntimeChangeSettings{
		Image: input.Image, CPUs: input.CPUs, Memory: input.Memory, Command: input.Command,
		ShmSizeMiB: input.ShmSizeMiB, HealthIntervalSeconds: input.HealthIntervalSeconds,
		HealthTimeoutSeconds: input.HealthTimeoutSeconds, HealthStartPeriodSeconds: input.HealthStartPeriodSeconds,
		HealthRetries: input.HealthRetries, Parameters: input.Parameters, ConfigFile: input.ConfigFile,
	}
	if input.AdditionalVolumes != nil {
		mounts := make([]apiTypes.BackingPostgresAdditionalVolume, 0, len(*input.AdditionalVolumes))
		for _, mount := range *input.AdditionalVolumes {
			mounts = append(mounts, apiTypes.BackingPostgresAdditionalVolume(mount))
		}
		settings.AdditionalVolumes = &mounts
	}
	return settings
}
