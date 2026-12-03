// Package operatorchatprovider streams model responses from the configured provider.
package operatorchatprovider

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"mime"
	"net/http"
	"strings"
	"time"

	model "github.com/AlanD20/groundplane/internal/common/operatorchatmodel"
	"github.com/AlanD20/groundplane/pkg/errs"
)

const (
	openAIEndpoint    = "https://api.openai.com/v1/responses"
	anthropicEndpoint = "https://api.anthropic.com/v1/messages"
	maxRequestBytes   = 1 << 20
	maxStreamBytes    = 4 << 20
	maxEventBytes     = 1 << 20
	maxTextBytes      = 128 << 10
	maxArgumentBytes  = 64 << 10
	maxToolCalls      = 16
)

type HTTPDoer interface {
	Do(*http.Request) (*http.Response, error)
}

type Client struct {
	http HTTPDoer
}

func NewClient(doer HTTPDoer) *Client {
	if doer == nil {
		doer = &http.Client{
			Timeout:       90 * time.Second,
			CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
		}
	}
	return &Client{http: doer}
}

func (client *Client) Stream(ctx context.Context, input model.Request, emit func(string) error) (model.Result, error) {
	if input.Model == "" || input.Secret == "" || input.MaxOutputTokens < 0 {
		return model.Result{}, errs.New(
			errs.KindValidationFailed,
			"AI provider credentials, model, or output limit are invalid",
		)
	}
	var body []byte
	var endpoint string
	var err error
	switch input.Provider {
	case model.OpenAI, model.ChatGPT:
		endpoint = openAIEndpoint
		body, err = openAIRequest(input)
	case model.Anthropic:
		endpoint = anthropicEndpoint
		body, err = anthropicRequest(input)
	default:
		return model.Result{}, errs.New(errs.KindValidationFailed, "AI provider is unsupported")
	}
	if err != nil {
		return model.Result{}, err
	}
	defer clear(body)
	if len(body) > maxRequestBytes {
		return model.Result{}, errs.New(errs.KindRequestTooLarge, "AI request exceeds the provider request size limit")
	}
	request, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewReader(body))
	if err != nil {
		return model.Result{}, errs.New(errs.KindInternal, "AI provider request could not be created")
	}
	request.Header.Set("Accept", "text/event-stream")
	request.Header.Set("Content-Type", "application/json")
	if input.Provider == model.Anthropic {
		request.Header.Set("x-api-key", input.Secret)
		request.Header.Set("anthropic-version", "2023-06-01")
	} else {
		request.Header.Set("Authorization", "Bearer "+input.Secret)
	}
	response, err := client.http.Do(request)
	if err != nil {
		if ctx.Err() != nil {
			return model.Result{}, ctx.Err()
		}
		return model.Result{}, errs.New(errs.KindRequestUnavailable, "Could not connect to the AI provider")
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusOK {
		slog.WarnContext(
			ctx,
			"AI provider rejected inference request",
			"provider",
			input.Provider,
			"status",
			response.StatusCode,
		)
		return model.Result{}, statusError(response.StatusCode)
	}
	mediaType, _, _ := mime.ParseMediaType(response.Header.Get("Content-Type"))
	if input.Provider == model.Anthropic && mediaType != "text/event-stream" {
		return model.Result{}, errs.New(
			errs.KindRequestUnavailable,
			"AI provider returned an unexpected response format",
		)
	}

	var result model.Result
	if input.Provider == model.Anthropic {
		result, err = streamAnthropic(response.Body, emit)
	} else {
		result, err = readOpenAIResponse(ctx, response.Body, mediaType, emit)
	}
	if ctx.Err() != nil {
		return model.Result{}, ctx.Err()
	}
	if err != nil {
		return model.Result{}, err
	}
	return result, nil
}

func statusError(status int) error {
	switch {
	case status == http.StatusUnauthorized || status == http.StatusForbidden:
		return errs.New(errs.KindRequestForbidden, "AI provider rejected the credentials or access to this model")
	case status == http.StatusBadRequest || status == http.StatusNotFound || status == http.StatusUnprocessableEntity:
		return errs.New(errs.KindValidationFailed, "AI provider rejected the selected model or request")
	case status == http.StatusTooManyRequests:
		return errs.New(errs.KindRequestUnavailable, "AI provider usage or rate limit was reached")
	case status == http.StatusPaymentRequired:
		return errs.New(errs.KindRequestUnavailable, "AI provider billing or plan access is required")
	default:
		return errs.New(errs.KindRequestUnavailable, "AI provider is temporarily unavailable")
	}
}

type streamResult struct {
	value model.Result
	text  strings.Builder
}

func (result *streamResult) appendText(text string, emit func(string) error) error {
	if len(text) > maxTextBytes-result.text.Len() {
		return errs.New(errs.KindRequestTooLarge, "AI response exceeded the text size limit")
	}
	result.text.WriteString(text)
	if text != "" && emit != nil {
		return emit(text)
	}
	return nil
}

func (result *streamResult) appendCall(id, name string, arguments json.RawMessage) error {
	if len(result.value.ToolCalls) >= maxToolCalls || len(arguments) > maxArgumentBytes {
		return errs.New(errs.KindRequestTooLarge, "AI response exceeded the tool call limit")
	}
	if id == "" || name == "" || !validJSONObject(arguments) {
		return invalidProviderStream()
	}
	for _, call := range result.value.ToolCalls {
		if call.ID == id {
			return invalidProviderStream()
		}
	}
	result.value.ToolCalls = append(result.value.ToolCalls, model.ToolCall{ID: id, Name: name, Arguments: arguments})
	return nil
}

func validJSONObject(raw json.RawMessage) bool {
	raw = bytes.TrimSpace(raw)
	return len(raw) > 0 && raw[0] == '{' && json.Valid(raw)
}

func invalidProviderStream() error {
	return errs.New(errs.KindRequestUnavailable, "AI provider returned an invalid response stream")
}

// readEvents requires a terminal message from the protocol-specific decoder.
// Incomplete SSE frames are discarded at EOF.
func readEvents(body io.Reader, consume func(string, []byte) (bool, error)) error {
	limited := &io.LimitedReader{R: body, N: maxStreamBytes + 1}
	scanner := bufio.NewScanner(limited)
	scanner.Buffer(make([]byte, 4096), maxEventBytes)
	var event bytes.Buffer
	var eventName string
	for scanner.Scan() {
		if limited.N == 0 {
			break
		}
		line := scanner.Bytes()
		if len(line) == 0 {
			if event.Len() != 0 {
				done, err := consume(eventName, event.Bytes())
				if done || err != nil {
					return err
				}
			}
			event.Reset()
			eventName = ""
			continue
		}
		if name, ok := bytes.CutPrefix(line, []byte("event:")); ok {
			eventName = string(bytes.TrimPrefix(name, []byte(" ")))
			continue
		}
		data, found := bytes.CutPrefix(line, []byte("data:"))
		if !found {
			continue
		}
		data, _ = bytes.CutPrefix(data, []byte(" "))
		if event.Len()+len(data)+1 > maxEventBytes {
			return errs.New(errs.KindRequestTooLarge, "AI response exceeded the event size limit")
		}
		if event.Len() != 0 {
			event.WriteByte('\n')
		}
		event.Write(data)
	}
	if limited.N == 0 {
		return errs.New(errs.KindRequestTooLarge, "AI response exceeded the stream size limit")
	}
	if scanner.Err() != nil {
		return invalidProviderStream()
	}
	return errs.New(errs.KindRequestUnavailable, "AI provider disconnected before completing the response")
}
