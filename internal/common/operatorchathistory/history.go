// Package operatorchathistory defines the Controller's saved chat history.
package operatorchathistory

import (
	"context"
	"time"

	"github.com/AlanD20/groundplane/internal/common/workexecution"
)

const (
	// MaxMessages bounds a transcript read to the most recent saved messages.
	// Older messages stay on disk until the conversation is deleted.
	MaxMessages = 512
	// MaxListLimit bounds one page of conversation summaries.
	MaxListLimit = 100
	// MaxTaskCandidates bounds the Task candidates restored into a conversation.
	MaxTaskCandidates = 128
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
	TaskID    string
	CreatedAt time.Time
}

type Store interface {
	Create(ctx context.Context, conversation Conversation) error
	// List returns summaries ordered by most recent activity.
	List(ctx context.Context, owner string, offset, limit int) ([]Conversation, error)
	// Load returns the most recently accepted messages in their original order.
	Load(ctx context.Context, owner, id string) (Conversation, []Message, error)
	// Append returns false on an exact replay of the saved role, text and Task attachment.
	Append(ctx context.Context, owner, id string, message Message) (bool, error)
	Delete(ctx context.Context, owner, id string) error
}

// TaskCandidate identifies the Task proposed for native acceptance. It is not
// proof of acceptance and carries no authority to submit or resume work.
type TaskCandidate struct {
	ApprovalID string
	TaskID     string
	Tool       string
	TargetID   string
	Action     workexecution.Action
	Scope      workexecution.Scope
	CreatedAt  time.Time
}

// NativeAction identifies reviewed tools that submit durable native Tasks.
func NativeAction(tool string) workexecution.Action {
	switch tool {
	case "apply_blueprint":
		return workexecution.ActionApply
	case "deploy_service":
		return workexecution.ActionDeploy
	case "rollback_service":
		return workexecution.ActionRollback
	case "move_service":
		return workexecution.ActionMove
	case "activate_prepared_software":
		return workexecution.ActionActivate
	default:
		return ""
	}
}

type TaskCandidateStore interface {
	RecordTaskCandidate(ctx context.Context, owner, chat string, candidate TaskCandidate) error
	FindTaskCandidate(ctx context.Context, owner, chat, approval string) (TaskCandidate, bool, error)
	// ListTaskCandidates returns up to MaxTaskCandidates recent candidates in chronological order.
	ListTaskCandidates(ctx context.Context, owner, chat string) ([]TaskCandidate, error)
}
