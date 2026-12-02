package apiclient

import (
	"context"
	"net/http"

	"github.com/AlanD20/groundplane/internal/cli/apiclient/generated"
	"github.com/AlanD20/groundplane/pkg/api"
)

const remoteAgentSetupPath = "/api/v1/controller/remote-agent-setup"

func (c *Client) ShowRemoteAgentSetup(ctx context.Context) (api.RemoteAgentSetupStatus, error) {
	client, err := c.generatedHumanClient()
	if err != nil {
		return api.RemoteAgentSetupStatus{}, err
	}
	response, err := client.ControllerRemoteAgentSetupShowWithResponse(ctx)
	if err != nil {
		return api.RemoteAgentSetupStatus{}, generatedCallError(ctx, http.MethodGet, remoteAgentSetupPath, err)
	}
	return decodeRemoteHostResponse[api.RemoteAgentSetupStatus](
		http.MethodGet, remoteAgentSetupPath, response.HTTPResponse, response.Body, http.StatusOK,
	)
}

func (c *Client) EnableRemoteAgentSetup(
	ctx context.Context,
	request api.RemoteAgentSetupRequest,
	key string,
) (api.RemoteAgentSetupStatus, error) {
	key, err := remoteHostKey(key)
	if err != nil {
		return api.RemoteAgentSetupStatus{}, err
	}
	client, err := c.generatedHumanClient()
	if err != nil {
		return api.RemoteAgentSetupStatus{}, err
	}
	input := generated.ControllerRemoteAgentSetupEnableJSONRequestBody{ListenAddress: request.ListenAddress}
	if request.ServerName != "" {
		input.ServerName = &request.ServerName
	}
	if request.AgentImage != "" {
		input.AgentImage = &request.AgentImage
	}
	response, err := client.ControllerRemoteAgentSetupEnableWithResponse(
		ctx, &generated.ControllerRemoteAgentSetupEnableParams{IdempotencyKey: key}, input,
	)
	if err != nil {
		return api.RemoteAgentSetupStatus{}, generatedCallError(ctx, http.MethodPost, remoteAgentSetupPath, err)
	}
	return decodeRemoteHostResponse[api.RemoteAgentSetupStatus](
		http.MethodPost, remoteAgentSetupPath, response.HTTPResponse, response.Body, http.StatusAccepted,
	)
}
