package operatorchatprovider

import (
	"encoding/json"
	"io"

	model "github.com/AlanD20/groundplane/internal/common/operatorchatmodel"
	"github.com/AlanD20/groundplane/pkg/errs"
)

type openAIInput struct {
	Type      string       `json:"type"`
	Role      string       `json:"role,omitempty"`
	Content   string       `json:"content,omitempty"`
	CallID    string       `json:"call_id,omitempty"`
	Name      string       `json:"name,omitempty"`
	Arguments string       `json:"arguments,omitempty"`
	Output    *string      `json:"output,omitempty"`
	Tools     []openAITool `json:"tools,omitempty"`
}

type openAITool struct {
	Type        string          `json:"type"`
	Name        string          `json:"name"`
	Description string          `json:"description,omitempty"`
	Parameters  json.RawMessage `json:"parameters"`
	Strict      bool            `json:"strict"`
}

func openAIRequest(input model.Request) ([]byte, error) {
	payload := struct {
		Model           string            `json:"model"`
		Instructions    string            `json:"instructions,omitempty"`
		Input           []json.RawMessage `json:"input"`
		Tools           []openAITool      `json:"tools,omitempty"`
		Include         []string          `json:"include,omitempty"`
		MaxOutputTokens int               `json:"max_output_tokens,omitempty"`
		Store           bool              `json:"store"`
		Stream          bool              `json:"stream"`
	}{
		Model: input.Model, Instructions: input.Instructions, Stream: true,
		Input: make([]json.RawMessage, 0, len(input.Messages)), MaxOutputTokens: input.MaxOutputTokens,
	}
	toInput := func(item openAIInput) error {
		raw, err := json.Marshal(item)
		if err != nil {
			return errs.New(errs.KindValidationFailed, "AI request contains invalid tool definitions")
		}
		payload.Input = append(payload.Input, raw)
		return nil
	}

	for _, tool := range input.Tools {
		payload.Tools = append(payload.Tools, openAITool{
			Type: "function", Name: tool.Name, Description: tool.Description, Parameters: tool.Schema,
		})
	}
	if len(payload.Tools) != 0 {
		payload.Include = []string{"reasoning.encrypted_content"}
	}
	if input.Provider == model.ChatGPT {
		payload.MaxOutputTokens = 0
		if len(payload.Tools) != 0 {
			if err := toInput(openAIInput{Type: "additional_tools", Role: "developer", Tools: payload.Tools}); err != nil {
				return nil, err
			}
			payload.Tools = nil
		}
	}

	for _, message := range input.Messages {
		for _, result := range message.ToolResults {
			if err := toInput(openAIInput{Type: "function_call_output", CallID: result.CallID, Output: &result.Output}); err != nil {
				return nil, err
			}
		}
		if message.Role == "assistant" && len(message.Continuation) > 0 {
			payload.Input = append(payload.Input, message.Continuation...)
			continue
		}
		if message.Text != "" {
			if err := toInput(openAIInput{Type: "message", Role: message.Role, Content: message.Text}); err != nil {
				return nil, err
			}
		}
		for _, call := range message.ToolCalls {
			if err := toInput(openAIInput{Type: "function_call", CallID: call.ID, Name: call.Name, Arguments: string(call.Arguments)}); err != nil {
				return nil, err
			}
		}
	}
	raw, err := json.Marshal(payload)
	if err != nil {
		return nil, errs.New(errs.KindValidationFailed, "AI request contains invalid conversation or tools")
	}
	return raw, nil
}

func streamOpenAI(body io.Reader, emit func(string) error) (model.Result, error) {
	var result streamResult
	err := readEvents(body, func(data []byte) (bool, error) {
		var event struct {
			Type     string `json:"type"`
			Delta    string `json:"delta"`
			Code     string `json:"code"`
			Response struct {
				Output []json.RawMessage `json:"output"`
				Error  struct {
					Code string `json:"code"`
				} `json:"error"`
				Incomplete struct {
					Reason string `json:"reason"`
				} `json:"incomplete_details"`
			} `json:"response"`
		}
		if err := json.Unmarshal(data, &event); err != nil {
			return false, invalidProviderStream()
		}
		switch event.Type {
		case "response.output_text.delta", "response.refusal.delta":
			return false, result.appendText(event.Delta, emit)
		case "error":
			return false, openAIStreamFailure(event.Code)
		case "response.failed":
			return false, openAIStreamFailure(event.Response.Error.Code)
		case "response.incomplete":
			if event.Response.Incomplete.Reason == "max_output_tokens" {
				return false, errs.New(errs.KindRequestUnavailable, "AI provider reached the response length limit")
			}
			return false, errs.New(errs.KindRequestUnavailable, "AI provider stopped before completing the response")
		case "response.completed":
			if event.Response.Output == nil {
				return false, invalidProviderStream()
			}
			for _, raw := range event.Response.Output {
				var item struct {
					Type      string `json:"type"`
					CallID    string `json:"call_id"`
					Name      string `json:"name"`
					Arguments string `json:"arguments"`
				}
				if err := json.Unmarshal(raw, &item); err != nil {
					return false, invalidProviderStream()
				}
				if item.Type == "function_call" {
					if err := result.appendCall(item.CallID, item.Name, json.RawMessage(item.Arguments)); err != nil {
						return false, err
					}
				}
			}
			if len(result.value.ToolCalls) != 0 {
				result.value.Continuation = event.Response.Output
			}
			return true, nil
		default:
			return false, nil
		}
	})
	if err != nil {
		return model.Result{}, err
	}
	result.value.Text = result.text.String()
	return result.value, nil
}

func openAIStreamFailure(code string) error {
	switch code {
	case "rate_limit_exceeded", "insufficient_quota":
		return errs.New(errs.KindRequestUnavailable, "AI provider usage or rate limit was reached")
	case "context_length_exceeded":
		return errs.New(errs.KindRequestTooLarge, "This conversation exceeds the selected model's context limit")
	case "invalid_prompt", "invalid_request_error":
		return errs.New(errs.KindValidationFailed, "AI provider rejected the selected model or request")
	case "model_not_found", "unsupported_model":
		return errs.New(errs.KindValidationFailed, "AI provider could not use the selected model")
	default:
		return errs.New(errs.KindRequestUnavailable, "AI provider could not complete the response")
	}
}
