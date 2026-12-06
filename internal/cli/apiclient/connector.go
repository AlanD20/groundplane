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

func (c *Client) CreateConnector(
	ctx context.Context,
	environmentID string,
	input apiTypes.ConnectorCreateRequest,
) (apiTypes.Connector, error) {
	if input.PathStyle == nil {
		return apiTypes.Connector{}, errs.New(errs.KindValidationFailed, "connector path_style is required")
	}
	client, err := c.generatedHumanClient()
	if err != nil {
		return apiTypes.Connector{}, err
	}
	credentials := struct {
		AccessKey generated.ConnectorCredentialInput `json:"access_key"`
		SecretKey generated.ConnectorCredentialInput `json:"secret_key"`
	}{}
	hasAccessKey := false
	hasSecretKey := false
	for name, credential := range input.Credentials {
		converted := connectorCredentialInputToGenerated(credential)
		switch name {
		case "access_key":
			credentials.AccessKey = converted
			hasAccessKey = true
		case "secret_key":
			credentials.SecretKey = converted
			hasSecretKey = true
		default:
			return apiTypes.Connector{}, errs.Newf(
				errs.KindValidationFailed,
				"connector credential %q is not supported",
				name,
			)
		}
	}
	if !hasAccessKey || !hasSecretKey {
		return apiTypes.Connector{}, errs.New(
			errs.KindValidationFailed,
			"connector access_key and secret_key credentials are required",
		)
	}
	body := generated.ConnectorCreateRequest{
		Name: input.Name, Kind: input.Kind, Endpoint: input.Endpoint, Bucket: input.Bucket,
		Region: input.Region, PathStyle: *input.PathStyle, Credentials: credentials,
	}
	if input.Prefix != "" {
		body.Prefix = &input.Prefix
	}
	response, err := client.ConnectorCreateWithResponse(
		ctx,
		&generated.ConnectorCreateParams{
			Environment: environmentID, IdempotencyKey: ids.NewULID(),
		},
		body,
	)
	if err != nil {
		return apiTypes.Connector{}, generatedCallError(ctx, http.MethodPost, "/api/v1/connectors", err)
	}
	if err := generatedResponseError(
		http.MethodPost,
		"/api/v1/connectors",
		response.HTTPResponse,
		response.Body,
		http.StatusCreated,
	); err != nil {
		return apiTypes.Connector{}, err
	}
	parsed := response.JSON201
	if parsed == nil {
		parsed = &generated.Connector{}
		if err := decodeSingleJSON(
			http.MethodPost,
			"/api/v1/connectors",
			bytes.NewReader(response.Body),
			parsed,
		); err != nil {
			return apiTypes.Connector{}, err
		}
	}
	return connectorFromGenerated(*parsed), nil
}

func (c *Client) ListConnectors(
	ctx context.Context,
	environmentID string,
	limit int,
	cursor string,
) (apiTypes.Page[apiTypes.Connector], error) {
	client, err := c.generatedHumanClient()
	if err != nil {
		return apiTypes.Page[apiTypes.Connector]{}, err
	}
	params := &generated.ConnectorListParams{Environment: environmentID}
	if limit != 0 {
		value := int64(limit)
		params.Limit = &value
	}
	if cursor != "" {
		params.Cursor = &cursor
	}
	response, err := client.ConnectorListWithResponse(ctx, params)
	if err != nil {
		return apiTypes.Page[apiTypes.Connector]{}, generatedCallError(
			ctx,
			http.MethodGet,
			"/api/v1/connectors",
			err,
		)
	}
	if err := generatedResponseError(
		http.MethodGet,
		"/api/v1/connectors",
		response.HTTPResponse,
		response.Body,
		http.StatusOK,
	); err != nil {
		return apiTypes.Page[apiTypes.Connector]{}, err
	}
	parsed := response.JSON200
	if parsed == nil {
		parsed = &generated.PageConnector{}
		if err := decodeSingleJSON(
			http.MethodGet,
			"/api/v1/connectors",
			bytes.NewReader(response.Body),
			parsed,
		); err != nil {
			return apiTypes.Page[apiTypes.Connector]{}, err
		}
	}
	items := []generated.Connector(nil)
	if parsed.Items != nil {
		items = *parsed.Items
	}
	page := apiTypes.Page[apiTypes.Connector]{Items: make([]apiTypes.Connector, len(items))}
	if parsed.NextCursor != nil {
		page.NextCursor = *parsed.NextCursor
	}
	for index, item := range items {
		page.Items[index] = connectorFromGenerated(item)
	}
	return page, nil
}

func (c *Client) ShowConnector(ctx context.Context, id string) (apiTypes.Connector, error) {
	client, err := c.generatedHumanClient()
	if err != nil {
		return apiTypes.Connector{}, err
	}
	path := "/api/v1/connectors/" + id
	response, err := client.ConnectorShowWithResponse(ctx, id)
	if err != nil {
		return apiTypes.Connector{}, generatedCallError(ctx, http.MethodGet, path, err)
	}
	if err := generatedResponseError(
		http.MethodGet,
		path,
		response.HTTPResponse,
		response.Body,
		http.StatusOK,
	); err != nil {
		return apiTypes.Connector{}, err
	}
	parsed := response.JSON200
	if parsed == nil {
		parsed = &generated.Connector{}
		if err := decodeSingleJSON(http.MethodGet, path, bytes.NewReader(response.Body), parsed); err != nil {
			return apiTypes.Connector{}, err
		}
	}
	return connectorFromGenerated(*parsed), nil
}

func (c *Client) RemoveConnector(ctx context.Context, id string, after []string) (apiTypes.TaskAccepted, error) {
	client, err := c.generatedHumanClient()
	if err != nil {
		return apiTypes.TaskAccepted{}, err
	}
	path := "/api/v1/connectors/" + id
	response, err := client.ConnectorRemoveWithResponse(
		ctx,
		id,
		&generated.ConnectorRemoveParams{IdempotencyKey: ids.NewULID()},
		generated.ConnectorRemoveJSONRequestBody{After: optionalServiceStrings(after)},
	)
	if err != nil {
		return apiTypes.TaskAccepted{}, generatedCallError(ctx, http.MethodDelete, path, err)
	}
	if err := generatedResponseError(
		http.MethodDelete, path, response.HTTPResponse, response.Body, http.StatusAccepted,
	); err != nil {
		return apiTypes.TaskAccepted{}, err
	}
	return generatedTaskAccepted(http.MethodDelete, path, response.Body, response.JSON202)
}

func connectorFromGenerated(connector generated.Connector) apiTypes.Connector {
	prefix := ""
	if connector.Prefix != nil {
		prefix = *connector.Prefix
	}
	credentials := make(map[string]apiTypes.ConnectorCredential, len(connector.Credentials))
	for name, credential := range connector.Credentials {
		secretRef := ""
		if credential.SecretRef != nil {
			secretRef = *credential.SecretRef
		}
		entryID := ""
		if credential.EntryId != nil {
			entryID = *credential.EntryId
		}
		credentials[name] = apiTypes.ConnectorCredential{
			Kind: apiTypes.ConnectorCredentialKind(credential.Kind), SecretRef: secretRef,
			EntryID: entryID,
		}
	}
	return apiTypes.Connector{
		ID: connector.Id, EnvironmentID: connector.EnvironmentId, Name: connector.Name,
		Kind: connector.Kind, Endpoint: connector.Endpoint, Bucket: connector.Bucket,
		Prefix: prefix, Region: connector.Region, PathStyle: connector.PathStyle,
		Credentials: credentials,
	}
}

func connectorCredentialInputToGenerated(
	credential apiTypes.ConnectorCredentialInput,
) generated.ConnectorCredentialInput {
	converted := generated.ConnectorCredentialInput{}
	if credential.SecretRef != "" {
		converted.SecretRef = &credential.SecretRef
	}
	if credential.EntryID != "" {
		converted.EntryId = &credential.EntryID
	}
	if credential.Value != "" {
		converted.Value = &credential.Value
	}
	return converted
}
