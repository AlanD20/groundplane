// Package operatorchatadmin defines the local bootstrap CLI contract.
package operatorchatadmin

import "time"

type InviteRequest struct {
	Label       string
	AllowWrite  bool
	Controller  bool
	AllHosts    bool
	AgentIDs    []string
	TenantSlugs []string
}

type Invite struct {
	OperatorID string
	Secret     string
	Origin     string
	ExpiresAt  time.Time
}
