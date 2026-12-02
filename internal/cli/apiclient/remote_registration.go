package apiclient

import (
	"context"
	"math"
	"net/http"

	"github.com/AlanD20/groundplane/internal/cli/apiclient/generated"
	"github.com/AlanD20/groundplane/pkg/api"
	"github.com/AlanD20/groundplane/pkg/errs"
)

func (c *Client) IssueRemoteHostRegistration(ctx context.Context, id string,
	generation uint64, key string,
) (api.RemoteHostRegistration, error) {
	if generation > math.MaxInt64 {
		return api.RemoteHostRegistration{}, errs.New(errs.KindValidationFailed, "Remote Agent generation is invalid")
	}
	key, err := remoteHostKey(key)
	if err != nil {
		return api.RemoteHostRegistration{}, err
	}
	client, err := c.generatedHumanClient()
	if err != nil {
		return api.RemoteHostRegistration{}, err
	}
	path := remoteHostsPath + "/" + id + "/registration"
	response, err := client.RemoteHostIssueRegistrationWithResponse(ctx, id,
		&generated.RemoteHostIssueRegistrationParams{IdempotencyKey: key},
		generated.RemoteHostIssueRegistrationJSONRequestBody{ExpectedGeneration: int64(generation)})
	if err != nil {
		return api.RemoteHostRegistration{}, generatedCallError(ctx, http.MethodPost, path, err)
	}
	return decodeRemoteHostResponse[api.RemoteHostRegistration](
		http.MethodPost, path, response.HTTPResponse, response.Body, http.StatusCreated)
}

func (c *Client) RevealRemoteHostRegistration(
	ctx context.Context,
	id, registrationID string,
) (api.RemoteHostRegistration, error) {
	client, err := c.generatedHumanClient()
	if err != nil {
		return api.RemoteHostRegistration{}, err
	}
	path := remoteHostsPath + "/" + id + "/registration/reveal"
	response, err := client.RemoteHostRevealRegistrationWithResponse(ctx, id,
		&generated.RemoteHostRevealRegistrationParams{RegistrationId: registrationID})
	if err != nil {
		return api.RemoteHostRegistration{}, generatedCallError(ctx, http.MethodPost, path, err)
	}
	defer clear(response.Body)
	return decodeRemoteHostResponse[api.RemoteHostRegistration](
		http.MethodPost, path, response.HTTPResponse, response.Body, http.StatusOK)
}

func (c *Client) CancelRemoteHostRegistration(ctx context.Context, id, registrationID, key string) error {
	key, err := remoteHostKey(key)
	if err != nil {
		return err
	}
	client, err := c.generatedHumanClient()
	if err != nil {
		return err
	}
	path := remoteHostsPath + "/" + id + "/registration"
	response, err := client.RemoteHostCancelRegistrationWithResponse(ctx, id,
		&generated.RemoteHostCancelRegistrationParams{IdempotencyKey: key, RegistrationId: registrationID})
	if err != nil {
		return generatedCallError(ctx, http.MethodDelete, path, err)
	}
	return generatedResponseError(http.MethodDelete, path, response.HTTPResponse, response.Body, http.StatusNoContent)
}
