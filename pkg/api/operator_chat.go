package api

import (
	"time"

	"github.com/AlanD20/groundplane/internal/common/operatorchatlink"
)

// OperatorChatAccess is the operator's requested access for one conversation.
// The Controller resolves the request into an exact, bounded host grant.
type OperatorChatAccess struct {
	Mode              string                         `json:"mode" enum:"read_only,read_write"`
	Hosts             string                         `json:"hosts" enum:"all,controller,agents"`
	AgentIDs          []string                       `json:"agent_ids" maxItems:"128" uniqueItems:"true"`
	HostCommandPolicy *OperatorChatHostCommandPolicy `json:"host_command_policy,omitempty"`
}

type OperatorChatHostCommandPolicy struct {
	Mode  string                        `json:"mode" enum:"ask,auto,no_approval"`
	Rules []OperatorChatHostCommandRule `json:"rules,omitempty" maxItems:"32"`
}

type OperatorChatHostCommandRule struct {
	HostID     string   `json:"host_id" minLength:"1" maxLength:"31"`
	Executable string   `json:"executable,omitempty" maxLength:"2048"`
	Args       []string `json:"args,omitempty" maxItems:"32"`
	Script     string   `json:"script,omitempty" maxLength:"2048"`
}

type OperatorChatHost struct {
	ID             string `json:"id"`
	Name           string `json:"name"`
	Kind           string `json:"kind" enum:"controller,agent"`
	ColocatedAgent bool   `json:"colocated_agent,omitempty"`
}

type OperatorChatConnection struct {
	ID       string `json:"id"`
	Provider string `json:"provider" enum:"chatgpt,openai,anthropic"`
	Label    string `json:"label"`
	Model    string `json:"model"`
}

type OperatorChatModel struct {
	Slug        string `json:"slug" minLength:"1" maxLength:"256"`
	DisplayName string `json:"display_name" minLength:"1" maxLength:"256"`
}

type OperatorChatCreateConnection struct {
	Provider string `json:"provider" enum:"openai,anthropic"`
	Label    string `json:"label" minLength:"1" maxLength:"120"`
	Model    string `json:"model" minLength:"1" maxLength:"100"`
	Secret   string `json:"secret" minLength:"1" maxLength:"2048" format:"password" writeOnly:"true"`
}

type OperatorChatStatus struct {
	Enabled       bool                     `json:"enabled"`
	Available     bool                     `json:"available"`
	Origin        string                   `json:"origin,omitempty"`
	Authenticated bool                     `json:"authenticated"`
	Hosts         []OperatorChatHost       `json:"hosts"`
	Connections   []OperatorChatConnection `json:"connections"`
}

type OperatorChatSetup struct {
	Origin string `json:"origin" minLength:"1" maxLength:"512"`
}

type OperatorChatCreateSession struct {
	OperatorChatAccess
	ConnectionID string `json:"connection_id" minLength:"1" maxLength:"64"`
	Model        string `json:"model,omitempty" maxLength:"256"`
	Page         string `json:"page,omitempty" maxLength:"512"`
}

type OperatorChatSession struct {
	OperatorChatAccess
	ID           string `json:"id"`
	StreamID     string `json:"stream_id"`
	ConnectionID string `json:"connection_id"`
	Model        string `json:"model"`
}

type OperatorChatHistoryItem struct {
	ID           string    `json:"id"`
	ConnectionID string    `json:"connection_id"`
	Model        string    `json:"model"`
	Title        string    `json:"title"`
	CreatedAt    time.Time `json:"created_at"`
	UpdatedAt    time.Time `json:"updated_at"`
}

type OperatorChatMessage struct {
	Text   string `json:"text" minLength:"1" maxLength:"16000"`
	TaskID string `json:"task_id,omitempty" maxLength:"31" doc:"Optional Task reference for this turn. Groundplane verifies access before sharing it with the model."`
}

type OperatorChatApprovalDecision struct {
	Approve bool `json:"approve"`
}

type OperatorChatCLISession struct {
	Credential string    `json:"credential"`
	ExpiresAt  time.Time `json:"expires_at"`
}

type OperatorChatLinkStart struct {
	ConnectionID string    `json:"connection_id"`
	Origin       string    `json:"origin"`
	Code         string    `json:"code"`
	ExpiresAt    time.Time `json:"expires_at"`
}

type OperatorChatLinkCheck struct {
	Code string `json:"code" pattern:"^[A-Za-z0-9_-]{43}$" writeOnly:"true"`
}

type OperatorChatLinkComplete struct {
	Code        string                       `json:"code" minLength:"43" maxLength:"43" writeOnly:"true"`
	Model       string                       `json:"model" minLength:"1" maxLength:"256"`
	Credentials operatorchatlink.Credentials `json:"credentials" writeOnly:"true"`
}

type OperatorChatEvent struct {
	Sequence   uint64 `json:"sequence"`
	Kind       string `json:"kind" enum:"user,text,tool_started,tool_result,approval,done,error,stopped,scope"`
	Text       string `json:"text,omitempty"`
	Tool       string `json:"tool,omitempty"`
	Target     string `json:"target,omitempty"`
	ApprovalID string `json:"approval_id,omitempty"`
	TaskID     string `json:"task_id,omitempty"`
	Command    string `json:"command,omitempty"`
	Status     string `json:"status,omitempty"`
}
