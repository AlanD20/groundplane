package apiclient

import (
	"context"
	"encoding/json"
	"net/http"
	"net/url"
	"strconv"

	"github.com/AlanD20/groundplane/pkg/api"
	"github.com/AlanD20/groundplane/pkg/errs"
)

const operatorChatBase = "/api/v1/operator-chat"

type OperatorChatClient struct {
	client     *Client
	credential string
}

func (c *Client) OperatorChat(credential string) OperatorChatClient {
	return OperatorChatClient{client: c, credential: credential}
}

func chatSessionPath(id string) string { return operatorChatBase + "/sessions/" + url.PathEscape(id) }

func (c OperatorChatClient) Status(ctx context.Context) (api.OperatorChatStatus, error) {
	var output api.OperatorChatStatus
	err := c.client.chatJSON(ctx, c.credential, http.MethodGet, operatorChatBase, nil, http.StatusOK, &output)
	return output, err
}

func (c OperatorChatClient) Setup(ctx context.Context, origin string) (api.OperatorChatStatus, error) {
	var output api.OperatorChatStatus
	err := c.client.chatJSON(ctx, "", http.MethodPost, operatorChatBase+"/setup",
		api.OperatorChatSetup{Origin: origin}, http.StatusOK, &output)
	return output, err
}

func (c OperatorChatClient) Models(ctx context.Context, id string) ([]api.OperatorChatModel, error) {
	var models []api.OperatorChatModel
	path := operatorChatBase + "/connections/" + url.PathEscape(id) + "/models"
	err := c.client.chatJSON(ctx, c.credential, http.MethodGet, path, nil, http.StatusOK, &models)
	return models, err
}

func (c OperatorChatClient) History(ctx context.Context, limit, offset int) ([]api.OperatorChatHistoryItem, error) {
	var output []api.OperatorChatHistoryItem
	query := url.Values{"limit": {strconv.Itoa(limit)}, "offset": {strconv.Itoa(offset)}}
	err := c.client.chatJSON(ctx, c.credential, http.MethodGet,
		operatorChatBase+"/history?"+query.Encode(), nil, http.StatusOK, &output)
	return output, err
}

func (c OperatorChatClient) OpenHistory(ctx context.Context, id string) (api.OperatorChatSession, error) {
	var output api.OperatorChatSession
	path := operatorChatBase + "/history/" + url.PathEscape(id) + "/open"
	err := c.client.chatJSON(ctx, c.credential, http.MethodPost, path, nil, http.StatusOK, &output)
	return output, err
}

func (c OperatorChatClient) Start(
	ctx context.Context,
	input api.OperatorChatCreateSession,
) (api.OperatorChatSession, error) {
	var output api.OperatorChatSession
	err := c.client.chatJSON(
		ctx,
		c.credential,
		http.MethodPost,
		operatorChatBase+"/sessions",
		input,
		http.StatusCreated,
		&output,
	)
	return output, err
}

func (c OperatorChatClient) Access(
	ctx context.Context,
	id string,
	input api.OperatorChatAccess,
) (api.OperatorChatSession, error) {
	var output api.OperatorChatSession
	err := c.client.chatJSON(
		ctx,
		c.credential,
		http.MethodPut,
		chatSessionPath(id)+"/access",
		input,
		http.StatusOK,
		&output,
	)
	return output, err
}

func (c OperatorChatClient) Connect(
	ctx context.Context,
	input api.OperatorChatCreateConnection,
) (api.OperatorChatConnection, error) {
	var output api.OperatorChatConnection
	err := c.client.chatJSON(
		ctx,
		c.credential,
		http.MethodPost,
		operatorChatBase+"/connections",
		input,
		http.StatusCreated,
		&output,
	)
	return output, err
}

func (c OperatorChatClient) Disconnect(ctx context.Context, id string) error {
	path := operatorChatBase + "/connections/" + url.PathEscape(id)
	return c.client.chatJSON(ctx, c.credential, http.MethodDelete, path, nil, http.StatusNoContent, nil)
}

func (c OperatorChatClient) Send(ctx context.Context, id string, message api.OperatorChatMessage) error {
	return c.client.chatJSON(ctx, c.credential, http.MethodPost, chatSessionPath(id)+"/messages",
		message, http.StatusAccepted, nil)
}

func (c OperatorChatClient) Stop(ctx context.Context, id string) error {
	return c.client.chatJSON(
		ctx,
		c.credential,
		http.MethodPost,
		chatSessionPath(id)+"/stop",
		nil,
		http.StatusNoContent,
		nil,
	)
}

func (c OperatorChatClient) Delete(ctx context.Context, id string) error {
	return c.client.chatJSON(ctx, c.credential, http.MethodDelete, chatSessionPath(id), nil, http.StatusNoContent, nil)
}

func (c OperatorChatClient) Decide(ctx context.Context, id, proposal string, approve bool) error {
	path := chatSessionPath(id) + "/approvals/" + url.PathEscape(proposal)
	return c.client.chatJSON(
		ctx,
		c.credential,
		http.MethodPost,
		path,
		api.OperatorChatApprovalDecision{Approve: approve},
		http.StatusNoContent,
		nil,
	)
}

func (c OperatorChatClient) Logout(ctx context.Context) error {
	return c.client.chatJSON(
		ctx,
		c.credential,
		http.MethodPost,
		operatorChatBase+"/auth/logout",
		nil,
		http.StatusNoContent,
		nil,
	)
}

func (c OperatorChatClient) Events(
	ctx context.Context, id, streamID string, after uint64, emit func(api.OperatorChatEvent) error,
) error {
	origin, err := c.client.OperatorChatHTTPSOrigin()
	if err != nil {
		return err
	}
	path := chatSessionPath(id) + "/events"
	return c.client.stream(ctx, path, map[string]string{"stream_id": streamID, "after": strconv.FormatUint(after, 10)},
		func(request *http.Request) {
			request.Header.Set("Authorization", "Bearer "+c.credential)
			request.Header.Set("Origin", origin)
		}, func(data string) error {
			var event api.OperatorChatEvent
			if err := json.Unmarshal([]byte(data), &event); err != nil {
				return errs.New(errs.KindRequestFailed, "invalid operator chat event")
			}
			return emit(event)
		})
}
