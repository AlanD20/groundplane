package operatorchatprovider

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	model "github.com/AlanD20/groundplane/internal/common/operatorchatmodel"
)

type testDoer func(*http.Request) (*http.Response, error)

func (do testDoer) Do(request *http.Request) (*http.Response, error) {
	return do(request)
}

type fragmentedStream struct {
	io.ReadCloser
	ctx context.Context
}

func (stream fragmentedStream) Read(data []byte) (int, error) {
	if err := stream.ctx.Err(); err != nil {
		return 0, err
	}
	return stream.ReadCloser.Read(data[:min(len(data), 7)])
}

func testClient(handler http.HandlerFunc) *Client {
	return NewClient(testDoer(func(request *http.Request) (*http.Response, error) {
		recorder := httptest.NewRecorder()
		handler.ServeHTTP(recorder, request)
		response := recorder.Result()
		response.Body = fragmentedStream{ReadCloser: response.Body, ctx: request.Context()}
		return response, nil
	}))
}

func writeTestSSE(response http.ResponseWriter, fragments ...string) {
	response.Header().Set("Content-Type", "text/event-stream; charset=utf-8")
	for _, fragment := range fragments {
		_, _ = io.WriteString(response, fragment)
		_ = http.NewResponseController(response).Flush()
	}
}

func TestApprovedSecretFormatDiscardsProviderEcho(t *testing.T) {
	const canary = "synthetic-secret-provider-canary"
	for _, tt := range []struct {
		reply string
		match bool
	}{
		{reply: "MATCH", match: true},
		{reply: canary},
	} {
		client := testClient(func(response http.ResponseWriter, request *http.Request) {
			body, err := io.ReadAll(request.Body)
			if err != nil || !strings.Contains(string(body), canary) ||
				strings.Contains(string(body), "other-context") {
				t.Error("provider request did not isolate the approved input")
			}
			delta, err := json.Marshal(tt.reply)
			if err != nil {
				t.Error(err)
			}
			writeTestSSE(response,
				"data: {\"type\":\"response.output_text.delta\",\"delta\":"+string(delta)+"}\n\n",
				"data: {\"type\":\"response.completed\",\"response\":{\"output\":[]}}\n\n",
			)
		})
		matched, err := client.CheckApprovedSecretFormat(t.Context(), model.Request{
			Provider: model.OpenAI, Secret: "api-key", Model: "test-model", Instructions: "other-context",
		}, model.SecretHex, []byte(canary))
		if matched != tt.match || (err == nil) != tt.match {
			t.Fatal("provider result escaped the closed match result")
		}
		if err != nil && strings.Contains(err.Error(), canary) {
			t.Fatal("provider echo leaked into the returned error")
		}
	}
}

func TestChatGPTPlanStreamAndStatelessToolContinuation(t *testing.T) {
	type inputItem struct {
		Type   string `json:"type"`
		Role   string `json:"role"`
		CallID string `json:"call_id"`
		Output string `json:"output"`
		Tools  []struct {
			Name string `json:"name"`
		} `json:"tools"`
	}
	client := testClient(func(response http.ResponseWriter, request *http.Request) {
		if request.URL.Path != "/v1/responses" || request.Header.Get("Authorization") != "Bearer plan-token" {
			t.Error("chat plan request did not use the Responses endpoint and access token")
		}
		var payload struct {
			Input           []inputItem     `json:"input"`
			Stream          bool            `json:"stream"`
			Store           *bool           `json:"store"`
			MaxOutputTokens json.RawMessage `json:"max_output_tokens"`
		}
		if json.NewDecoder(request.Body).Decode(&payload) != nil || len(payload.Input) == 0 {
			t.Error("could not decode the plan request")
			response.WriteHeader(http.StatusBadRequest)
			return
		}
		if !payload.Stream || payload.Store == nil || *payload.Store || payload.MaxOutputTokens != nil {
			t.Error("plan request used unsupported HTTP behavior")
		}
		tools := payload.Input[0]
		if tools.Type != "additional_tools" || tools.Role != "developer" || len(tools.Tools) != 1 ||
			tools.Tools[0].Name != "get_status" {
			t.Error("plan request must declare its available tool with the developer role")
			response.WriteHeader(http.StatusBadRequest)
			return
		}
		if len(payload.Input) > 2 {
			output := payload.Input[len(payload.Input)-1]
			prior := payload.Input[len(payload.Input)-2]
			if output.Type != "function_call_output" || output.CallID != "call_1" || output.Output != "healthy" ||
				prior.Type != "function_call" || payload.Input[2].Type != "reasoning" {
				t.Error("tool continuation lost the model's calls, reasoning, or matching result")
			}
			response.Header().Set("Content-Type", "application/octet-stream")
			_, _ = io.WriteString(
				response,
				"data: {\"type\":\"response.output_text.delta\",\"delta\":\"Healthy.\"}\n\n"+
					"data: {\"type\":\"response.completed\",\"response\":{\"output\":[]}}\n\n",
			)
			return
		}
		writeTestSSE(
			response,
			"event: response.output_text.delta\r\ndata: {\"type\":\"response.output_text.delta\",\r\n",
			"data: \"delta\":\"Checking. \"}\r\n\r\n: keepalive\r\n\r\n",
			"data: {\"type\":\"response.function_call_arguments.delta\",\"delta\":\"{\\\"\"}\n\n",
			"data: {\"type\":\"response.completed\",\"response\":{\"output\":[",
			"{\"type\":\"reasoning\",\"id\":\"rs_1\",\"encrypted_content\":\"opaque\"},",
			"{\"type\":\"function_call\",\"call_id\":\"call_1\",\"name\":\"get_status\",\"arguments\":\"{\\\"service\\\":\\\"web\\\"}\"}]}}\n\n",
		)
	})
	input := model.Request{
		Provider: model.ChatGPT, Secret: "plan-token", Model: "test-model", MaxOutputTokens: 2000,
		Messages: []model.Message{{Role: "user", Text: "Is web healthy?"}},
		Tools:    []model.Tool{{Name: "get_status", Schema: json.RawMessage(`{"type":"object"}`)}},
	}
	var emitted strings.Builder
	first, err := client.Stream(t.Context(), input, func(text string) error {
		emitted.WriteString(text)
		return nil
	})
	if err != nil || first.Text != "Checking. " || emitted.String() != first.Text ||
		len(first.ToolCalls) != 1 || string(first.ToolCalls[0].Arguments) != `{"service":"web"}` {
		t.Fatalf("wrong first response: %+v, %v", first, err)
	}
	input.Messages = append(
		input.Messages,
		model.Message{Role: "assistant", Continuation: first.Continuation},
		model.Message{
			Role:        "tool",
			ToolResults: []model.ToolResult{{CallID: first.ToolCalls[0].ID, Output: "healthy"}},
		},
	)
	second, err := client.Stream(t.Context(), input, nil)
	if err != nil || second.Text != "Healthy." || len(second.ToolCalls) != 0 {
		t.Fatalf("wrong continuation: %+v, %v", second, err)
	}
}

func TestAnthropicStreamAssemblesArgumentsAndRejectsDisconnect(t *testing.T) {
	for _, complete := range []bool{false, true} {
		client := testClient(func(response http.ResponseWriter, request *http.Request) {
			if request.URL.Path != "/v1/messages" || request.Header.Get("x-api-key") != "api-key" ||
				request.Header.Get("anthropic-version") != "2023-06-01" {
				t.Error("Claude request did not use the Messages endpoint and API key")
			}
			writeTestSSE(
				response,
				"data: {\"type\":\"content_block_start\",\"index\":0,\"content_block\":{\"type\":\"text\",\"text\":\"\"}}\n\n",
				"data: {\"type\":\"content_block_delta\",\"index\":0,\"delta\":{\"type\":\"text_delta\",\"text\":\"Looking up \"}}\n\n",
				"data: {\"type\":\"content_block_stop\",\"index\":0}\n\n",
				"data: {\"type\":\"content_block_start\",\"index\":1,\"content_block\":{\"type\":\"tool_use\",\"id\":\"tool_1\",\"name\":\"get_status\",\"input\":{}}}\n\n",
				"data: {\"type\":\"content_block_delta\",\"index\":1,\"delta\":{\"type\":\"input_json_delta\",\"partial_json\":\"{\\\"service\\\":\"}}\n\n",
				"data: {\"type\":\"content_block_delta\",\"index\":1,\"delta\":{\"type\":\"input_json_delta\",\"partial_json\":\"\\\"web\\\"}\"}}\n\n",
				"data: {\"type\":\"content_block_stop\",\"index\":1}\n\n",
				"data: {\"type\":\"message_delta\",\"delta\":{\"stop_reason\":\"tool_use\"}}\n\n",
			)
			if complete {
				_, _ = io.WriteString(response, "data: {\"type\":\"message_stop\"}\n\n")
			}
		})
		result, err := client.Stream(t.Context(), model.Request{
			Provider: model.Anthropic, Secret: "api-key", Model: "test-model", Messages: []model.Message{{Role: "user", Text: "Is web healthy?"}},
		}, nil)
		if !complete {
			if err == nil || len(result.ToolCalls) != 0 {
				t.Fatalf("disconnected stream returned callable tools: %+v, %v", result, err)
			}
		} else if err != nil || result.Text != "Looking up " || len(result.ToolCalls) != 1 ||
			string(result.ToolCalls[0].Arguments) != `{"service":"web"}` || len(result.Continuation) != 2 {
			t.Fatalf("wrong completed response: %+v, %v", result, err)
		}
	}
}

func TestProviderErrorRedactionAndStreamCancellation(t *testing.T) {
	rejected := testClient(func(response http.ResponseWriter, _ *http.Request) {
		http.Error(response, "provider included submitted secret: private-credential", http.StatusTooManyRequests)
	})
	input := model.Request{Provider: model.OpenAI, Secret: "private-credential", Model: "test-model"}
	if _, err := rejected.Stream(t.Context(), input, nil); err == nil || strings.Contains(err.Error(), input.Secret) {
		t.Fatalf("unsafe provider response error: %v", err)
	}

	canceled := testClient(func(response http.ResponseWriter, _ *http.Request) {
		writeTestSSE(response, "data: {\"type\":\"response.output_text.delta\",\"delta\":\"first\"}\n\n")
	})
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	_, err := canceled.Stream(ctx, input, func(string) error {
		cancel()
		return nil
	})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("stream did not return context cancellation: %v", err)
	}
}

func TestOpenAIStreamReportsLimitsWithoutReturningProviderText(t *testing.T) {
	input := model.Request{Provider: model.ChatGPT, Secret: "private-credential", Model: "test-model"}
	cases := []struct{ frame, mediaType, message string }{
		{
			"event: error\ndata: " + `{"code":"subscription_sharing_usage_limit_exceeded","message":"private-credential"}` + "\n\n",
			"text/event-stream",
			"AI provider usage or rate limit was reached",
		},
		{
			"data: " + `{"type":"response.failed","response":{"error":{"code":"unsupported_model","message":"private-credential"}}}` + "\n\n",
			"text/event-stream",
			"AI provider could not use the selected model",
		},
		{
			"data: " + `{"type":"response.incomplete","response":{"incomplete_details":{"reason":"max_output_tokens"}}}` + "\n\n",
			"text/event-stream",
			"AI provider reached the response length limit",
		},
		{
			`{"error":{"code":"subscription_sharing_usage_limit_exceeded","message":"private-credential"}}`,
			"application/json",
			"AI provider usage or rate limit was reached",
		},
		{
			"<html>private-credential</html>",
			"text/html",
			"AI provider returned a web page instead of a response stream",
		},
	}
	for _, sample := range cases {
		t.Run(sample.message, func(t *testing.T) {
			client := testClient(func(response http.ResponseWriter, _ *http.Request) {
				response.Header().Set("Content-Type", sample.mediaType)
				_, _ = io.WriteString(response, sample.frame)
			})
			if _, err := client.Stream(t.Context(), input, nil); err == nil ||
				!strings.Contains(err.Error(), sample.message) || strings.Contains(err.Error(), input.Secret) {
				t.Fatalf("unexpected stream error: %v", err)
			}
		})
	}
}

// CHAT-05: diagnose a provider failure without disclosing any provider data
// or anything the operator submitted with the selected model request.
func TestOpenAITerminalFailureDiagnosticIsClosed(t *testing.T) {
	const private = "synthetic-private-diagnostic-marker"
	var logs bytes.Buffer
	previous := slog.Default()
	slog.SetDefault(slog.New(slog.NewJSONHandler(&logs, nil)))
	t.Cleanup(func() { slog.SetDefault(previous) })
	for _, sample := range []struct {
		envelope, category, mediaType, body string
	}{
		{
			"sse_failed", "transient", "text/event-stream",
			"data: " + `{"type":"response.failed","response":{"id":"marker","error":{` +
				`"code":"subscription_sharing_usage_unavailable","message":"marker"}}}` + "\n\n",
		},
		{
			"sse_error", "missing_code", "text/event-stream",
			"event: error\ndata: " + `{"message":"marker"}` + "\n\n",
		},
		{
			"json_error", "unknown_code", "application/json",
			`{"error":{"code":"marker","message":"marker"}}`,
		},
		{
			"sse_incomplete", "limit", "text/event-stream",
			"data: " + `{"type":"response.incomplete","response":{"incomplete_details":{"reason":"max_output_tokens"}}}` + "\n\n",
		},
	} {
		t.Run(sample.envelope, func(t *testing.T) {
			logs.Reset()
			client := testClient(func(response http.ResponseWriter, _ *http.Request) {
				response.Header().Set("Content-Type", sample.mediaType)
				_, _ = io.WriteString(response, strings.ReplaceAll(sample.body, "marker", private))
			})
			_, err := client.Stream(t.Context(), model.Request{
				Provider: model.ChatGPT, Model: "test-model", Secret: private, Instructions: private,
			}, nil)
			output := logs.String()
			if err == nil || strings.Contains(err.Error(), private) || strings.Contains(output, private) ||
				strings.Contains(
					output,
					"subscription_sharing_usage_unavailable",
				) || strings.Contains(output, "max_output_tokens") {
				t.Fatal("terminal error exposed private context or was lost")
			}
			records := json.NewDecoder(&logs)
			var matching int
			for {
				var record struct {
					Message  string `json:"msg"`
					Level    string `json:"level"`
					Envelope string `json:"envelope"`
					Category string `json:"category"`
				}
				err := records.Decode(&record)
				if errors.Is(err, io.EOF) {
					break
				}
				if err != nil {
					t.Fatal(err)
				}
				if record.Message == "OpenAI response ended with a provider failure" {
					matching++
					if record.Level != "WARN" || record.Envelope != sample.envelope ||
						record.Category != sample.category {
						t.Fatalf("unexpected fixed terminal classification: %+v", record)
					}
				}
			}
			if matching != 1 {
				t.Fatalf("got %d terminal failure diagnostics, want one", matching)
			}
		})
	}
}
