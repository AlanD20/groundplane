package apiclient

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/url"
	"strings"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/pkg/api"
	"github.com/AlanD20/groundplane/pkg/errs"
)

func (c *Client) OperatorChatHTTPSOrigin() (string, error) {
	origin, err := url.Parse(c.BaseURL)
	if err != nil || origin.Scheme != "https" || origin.Hostname() == "" || origin.User != nil ||
		origin.Path != "" || origin.RawQuery != "" || origin.Fragment != "" {
		return "", errs.New(errs.KindMalformedRequest, "use the private HTTPS Groundplane Console origin with --host")
	}
	origin.Host = strings.TrimSuffix(strings.ToLower(origin.Host), ":443")
	return origin.String(), nil
}

func (c *Client) CompleteOperatorChatLink(
	ctx context.Context,
	input api.OperatorChatLinkComplete,
) (api.OperatorChatConnection, error) {
	var result api.OperatorChatConnection
	err := c.chatJSON(ctx, "", http.MethodPost, operatorChatBase+"/connections/chatgpt/complete",
		input, http.StatusCreated, &result)
	return result, err
}

func (c *Client) CheckOperatorChatLink(ctx context.Context, code string) error {
	return c.chatJSON(ctx, "", http.MethodPost, operatorChatBase+"/connections/chatgpt/check",
		api.OperatorChatLinkCheck{Code: code}, http.StatusNoContent, nil)
}

func (c *Client) chatJSON(
	ctx context.Context, credential, method, path string, input any, expected int, output any,
) error {
	origin, err := c.OperatorChatHTTPSOrigin()
	if err != nil {
		return err
	}
	var body []byte
	if input != nil {
		body, err = json.Marshal(input)
		if err != nil {
			return errs.Wrap(errs.KindInternal, err)
		}
	}
	defer clear(body)
	request, err := http.NewRequestWithContext(ctx, method, origin+path, bytes.NewReader(body))
	if err != nil {
		return errs.Wrap(errs.KindInternal, err)
	}
	if input != nil {
		request.Header.Set("Content-Type", "application/json")
	}
	request.Header.Set("Accept", "application/json")
	request.Header.Set("Origin", origin)
	if credential != "" {
		request.Header.Set("Authorization", "Bearer "+credential)
	}
	if method != http.MethodGet {
		request.Header.Set(idempotencyKeyHeader, ids.NewULID())
	}
	transport := *c.HTTP
	transport.CheckRedirect = func(_ *http.Request, _ []*http.Request) error { return http.ErrUseLastResponse }
	response, err := transport.Do(request)
	if err != nil {
		return generatedCallError(ctx, method, path, err)
	}
	defer response.Body.Close()
	if response.StatusCode != expected {
		return responseProblem(method, path, response)
	}
	if output == nil {
		return nil
	}
	return decodeSingleJSON(method, path, io.LimitReader(response.Body, 128<<10), output)
}
