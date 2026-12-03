// Package operatorchatmodel defines the inference boundary used by operator chat.
package operatorchatmodel

import "encoding/json"

const (
	OpenAI    = "openai"
	Anthropic = "anthropic"
	ChatGPT   = "chatgpt"
)

type Request struct {
	Provider        string
	Model           string
	Secret          string
	Instructions    string
	Messages        []Message
	Tools           []Tool
	MaxOutputTokens int
}

type Message struct {
	Role         string
	Text         string
	ToolCalls    []ToolCall
	ToolResults  []ToolResult
	Continuation []json.RawMessage
}

type Tool struct {
	Name        string
	Description string
	Schema      json.RawMessage
}

type ToolCall struct {
	ID        string
	Name      string
	Arguments json.RawMessage
}

type ToolResult struct {
	CallID string
	Output string
}

type Result struct {
	Text         string
	ToolCalls    []ToolCall
	Continuation []json.RawMessage
}
