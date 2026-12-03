package operatorchatprovider

import (
	"encoding/json"
	"io"
	"strings"

	model "github.com/AlanD20/groundplane/internal/common/operatorchatmodel"
	"github.com/AlanD20/groundplane/pkg/errs"
)

type anthropicBlock struct {
	Type      string          `json:"type"`
	Text      string          `json:"text,omitempty"`
	ID        string          `json:"id,omitempty"`
	Name      string          `json:"name,omitempty"`
	Input     json.RawMessage `json:"input,omitempty"`
	ToolUseID string          `json:"tool_use_id,omitempty"`
	Content   *string         `json:"content,omitempty"`
	Thinking  string          `json:"thinking,omitempty"`
	Signature string          `json:"signature,omitempty"`
	Data      string          `json:"data,omitempty"`
}

func anthropicRequest(input model.Request) ([]byte, error) {
	type toolDefinition struct {
		Name        string          `json:"name"`
		Description string          `json:"description,omitempty"`
		InputSchema json.RawMessage `json:"input_schema"`
	}
	type messageContent struct {
		Role    string            `json:"role"`
		Content []json.RawMessage `json:"content"`
	}
	payload := struct {
		Model     string           `json:"model"`
		System    string           `json:"system,omitempty"`
		Messages  []messageContent `json:"messages"`
		Tools     []toolDefinition `json:"tools,omitempty"`
		MaxTokens int              `json:"max_tokens"`
		Stream    bool             `json:"stream"`
	}{
		Model: input.Model, System: input.Instructions, MaxTokens: input.MaxOutputTokens, Stream: true,
	}
	if payload.MaxTokens == 0 {
		payload.MaxTokens = 2048
	}
	for _, tool := range input.Tools {
		payload.Tools = append(payload.Tools, toolDefinition{
			Name: tool.Name, Description: tool.Description, InputSchema: tool.Schema,
		})
	}
	for _, message := range input.Messages {
		if message.Role == "assistant" && len(message.Continuation) > 0 {
			payload.Messages = append(
				payload.Messages,
				messageContent{Role: message.Role, Content: message.Continuation},
			)
			continue
		}
		var blocks []anthropicBlock
		for _, result := range message.ToolResults {
			blocks = append(
				blocks,
				anthropicBlock{Type: "tool_result", ToolUseID: result.CallID, Content: &result.Output},
			)
		}
		if message.Text != "" {
			blocks = append(blocks, anthropicBlock{Type: "text", Text: message.Text})
		}
		for _, call := range message.ToolCalls {
			blocks = append(
				blocks,
				anthropicBlock{Type: "tool_use", ID: call.ID, Name: call.Name, Input: call.Arguments},
			)
		}
		content := messageContent{Role: message.Role}
		if len(message.ToolResults) > 0 {
			content.Role = "user"
		}
		for _, block := range blocks {
			raw, err := json.Marshal(block)
			if err != nil {
				return nil, errs.New(errs.KindValidationFailed, "AI request contains invalid tool arguments")
			}
			content.Content = append(content.Content, raw)
		}
		if len(content.Content) != 0 {
			payload.Messages = append(payload.Messages, content)
		}
	}
	raw, err := json.Marshal(payload)
	if err != nil {
		return nil, errs.New(errs.KindValidationFailed, "AI request contains invalid conversation or tools")
	}
	return raw, nil
}

func streamAnthropic(body io.Reader, emit func(string) error) (model.Result, error) {
	var result streamResult
	var blocks []json.RawMessage
	var active *anthropicBlock
	var activeIndex int
	var stopReason string
	var blockText, blockArguments strings.Builder
	err := readEvents(body, func(_ string, data []byte) (bool, error) {
		var event struct {
			Type         string          `json:"type"`
			Index        int             `json:"index"`
			ContentBlock *anthropicBlock `json:"content_block"`
			Delta        struct {
				Type        string `json:"type"`
				Text        string `json:"text"`
				PartialJSON string `json:"partial_json"`
				Thinking    string `json:"thinking"`
				Signature   string `json:"signature"`
				StopReason  string `json:"stop_reason"`
			} `json:"delta"`
		}
		if err := json.Unmarshal(data, &event); err != nil {
			return false, invalidProviderStream()
		}
		switch event.Type {
		case "content_block_start":
			if active != nil || event.ContentBlock == nil {
				return false, invalidProviderStream()
			}
			active, activeIndex = event.ContentBlock, event.Index
			switch active.Type {
			case "text":
				blockText.WriteString(active.Text)
				return false, result.appendText(active.Text, emit)
			case "thinking":
				blockText.WriteString(active.Thinking)
			}
		case "content_block_delta":
			if active == nil || activeIndex != event.Index {
				return false, invalidProviderStream()
			}
			switch event.Delta.Type {
			case "text_delta":
				if active.Type != "text" {
					return false, invalidProviderStream()
				}
				if err := result.appendText(event.Delta.Text, emit); err != nil {
					return false, err
				}
				blockText.WriteString(event.Delta.Text)
			case "input_json_delta":
				if active.Type != "tool_use" {
					return false, invalidProviderStream()
				}
				if len(event.Delta.PartialJSON) > maxArgumentBytes-blockArguments.Len() {
					return false, errs.New(
						errs.KindRequestTooLarge,
						"AI response exceeded the tool arguments size limit",
					)
				}
				blockArguments.WriteString(event.Delta.PartialJSON)
			case "thinking_delta":
				if active.Type != "thinking" {
					return false, invalidProviderStream()
				}
				blockText.WriteString(event.Delta.Thinking)
			case "signature_delta":
				if active.Type != "thinking" {
					return false, invalidProviderStream()
				}
				active.Signature = event.Delta.Signature
			}
		case "content_block_stop":
			if active == nil || activeIndex != event.Index {
				return false, invalidProviderStream()
			}
			switch active.Type {
			case "text":
				active.Text = blockText.String()
			case "thinking":
				active.Thinking = blockText.String()
			case "tool_use":
				if blockArguments.Len() != 0 {
					active.Input = json.RawMessage(blockArguments.String())
				}
				if err := result.appendCall(active.ID, active.Name, active.Input); err != nil {
					return false, err
				}
			}
			raw, err := json.Marshal(active)
			if err != nil {
				return false, invalidProviderStream()
			}
			blocks = append(blocks, raw)
			active = nil
			blockText.Reset()
			blockArguments.Reset()
		case "message_delta":
			if event.Delta.StopReason != "" {
				stopReason = event.Delta.StopReason
			}
		case "message_stop":
			if active != nil || stopReason == "" || (stopReason == "tool_use") != (len(result.value.ToolCalls) != 0) {
				return false, invalidProviderStream()
			}
			if stopReason == "max_tokens" || stopReason == "model_context_window_exceeded" ||
				stopReason == "pause_turn" {
				return false, errs.New(
					errs.KindRequestUnavailable,
					"AI provider stopped before completing the response",
				)
			}
			if len(result.value.ToolCalls) != 0 {
				result.value.Continuation = blocks
			}
			return true, nil
		case "error":
			return false, errs.New(errs.KindRequestUnavailable, "AI provider could not complete the response")
		}
		return false, nil
	})
	if err != nil {
		return model.Result{}, err
	}
	result.value.Text = result.text.String()
	return result.value, nil
}
