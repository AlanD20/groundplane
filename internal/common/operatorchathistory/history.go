// Package operatorchathistory defines the Controller's saved chat history.
package operatorchathistory

import (
	"context"
	"time"
)

const (
	// MaxMessages bounds a transcript read to the most recent saved messages.
	// Older messages stay on disk until the conversation is deleted.
	MaxMessages = 512
	// MaxListLimit bounds one page of conversation summaries.
	MaxListLimit = 100
)

type Conversation struct {
	ID           string
	Owner        string
	ConnectionID string
	Model        string
	Title        string
	CreatedAt    time.Time
	UpdatedAt    time.Time
}

type Message struct {
	Key       string
	Role      string
	Text      string
	CreatedAt time.Time
}

type Store interface {
	Create(ctx context.Context, conversation Conversation) error
	// List returns summaries ordered by most recent activity.
	List(ctx context.Context, owner string, offset, limit int) ([]Conversation, error)
	// Load returns the most recently accepted messages in their original order.
	Load(ctx context.Context, owner, id string) (Conversation, []Message, error)
	// Append returns false on an exact replay of the saved role and text.
	Append(ctx context.Context, owner, id string, message Message) (bool, error)
	Delete(ctx context.Context, owner, id string) error
}
