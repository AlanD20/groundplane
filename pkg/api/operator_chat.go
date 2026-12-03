package api

import (
	"time"

	"github.com/AlanD20/groundplane/internal/common/operatorchatlink"
)

// OperatorChatAccess is the operator's requested access for one conversation.
// The Controller resolves the request into an exact, bounded host grant.
type OperatorChatAccess struct {
	Mode     string   `json:"mode" enum:"read_only,read_write"`
	Hosts    string   `json:"hosts" enum:"all,controller,agents"`
	AgentIDs []string `json:"agent_ids" maxItems:"128" uniqueItems:"true"`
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

type OperatorChatCreateConnection struct {
	Provider string `json:"provider" enum:"openai,anthropic"`
	Label    string `json:"label" minLength:"1" maxLength:"120"`
	Model    string `json:"model" minLength:"1" maxLength:"100"`
	Secret   string `json:"secret" minLength:"1" maxLength:"2048" format:"password" writeOnly:"true"`
}

type OperatorChatStatus struct {
	Enabled       bool                     `json:"enabled"`
	Authenticated bool                     `json:"authenticated"`
	Hosts         []OperatorChatHost       `json:"hosts"`
	Connections   []OperatorChatConnection `json:"connections"`
}

type OperatorChatCreateSession struct {
	OperatorChatAccess
	ConnectionID string `json:"connection_id" minLength:"1" maxLength:"64"`
	Page         string `json:"page,omitempty" maxLength:"512"`
}

type OperatorChatSession struct {
	OperatorChatAccess
	ID           string `json:"id"`
	ConnectionID string `json:"connection_id"`
}

type OperatorChatMessage struct {
	Text string `json:"text" minLength:"1" maxLength:"16000"`
}

type OperatorChatApprovalDecision struct {
	Approve bool `json:"approve"`
}

type OperatorChatInvitation struct {
	Invitation string `json:"invitation" minLength:"32" maxLength:"128" format:"password" writeOnly:"true"`
}

type OperatorChatPIN struct {
	PIN string `json:"pin" minLength:"8" maxLength:"12" pattern:"^[0-9]{8,12}$" format:"password" writeOnly:"true"`
}

type OperatorChatPINEnrollment struct {
	OperatorChatInvitation
	OperatorChatPIN
}

type OperatorChatCeremony struct {
	ID        string    `json:"id"`
	Options   string    `json:"options" description:"JSON-encoded public key options"`
	ExpiresAt time.Time `json:"expires_at"`
}

type OperatorChatCeremonyResponse struct {
	ID         string `json:"id" minLength:"16" maxLength:"128"`
	Credential string `json:"credential" maxLength:"32768" writeOnly:"true"`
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
	Model       string                       `json:"model" minLength:"1" maxLength:"100"`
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
