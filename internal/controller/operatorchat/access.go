package operatorchat

import (
	"slices"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/operatorhostpolicy"
	"github.com/AlanD20/groundplane/pkg/api"
	"github.com/AlanD20/groundplane/pkg/errs"
)

const (
	ReadOnly          = "read_only"
	ReadWrite         = "read_write"
	All               = "all"
	Agents            = "agents"
	Control           = "controller"
	LocalControllerID = "controller"
)

// Host binds operator-facing host identity to its current enrolled generation.
// Changing an enrollment cannot silently retarget an existing conversation.
type Host struct {
	api.OperatorChatHost
	Generation       uint64
	PlacementID      string
	ColocatedAgentID string
	CommandID        string
}

func (host Host) IsAgentHost() bool {
	return host.Kind == "agent" || host.Kind == Control && host.ColocatedAgent
}

func (host Host) MatchesAgentPlacement(hostID, agentID string) bool {
	if host.Kind == Control {
		return host.ID == LocalControllerID && host.ColocatedAgent && host.PlacementID == hostID &&
			host.ColocatedAgentID == agentID
	}
	return host.Kind == "agent" && host.ID == hostID
}

type Authority struct {
	OperatorID string
	CanWrite   bool
	Revision   string
	Hosts      []Host
	// Nil means global. A non-nil list grants only those stable Tenant IDs.
	TenantIDs []string
}

func (actor Authority) GlobalResources() bool {
	return actor.TenantIDs == nil
}

func (actor Authority) RequireTenant(id string) error {
	if ids.Validate(ids.KindTenant, id) != nil || !actor.GlobalResources() && !slices.Contains(actor.TenantIDs, id) {
		return errs.New(errs.KindRequestForbidden, "Resource is outside the operator's Tenant grant")
	}
	return nil
}

type grant struct {
	request       api.OperatorChatAccess
	revision      string
	hosts         map[string]Host
	tenants       []string
	commandReview operatorhostpolicy.Policy
}

func resolveGrant(request api.OperatorChatAccess, authority Authority) (grant, error) {
	if authority.OperatorID == "" || authority.Revision == "" {
		return grant{}, errs.New(errs.KindRequestForbidden, "operator authentication required")
	}
	if request.Mode != ReadOnly && request.Mode != ReadWrite {
		return grant{}, errs.New(errs.KindMalformedRequest, "invalid chat access mode")
	}
	if request.Mode == ReadWrite && !authority.CanWrite {
		return grant{}, errs.New(errs.KindRequestForbidden, "operator cannot grant write access")
	}
	if request.Hosts != All && request.Hosts != Control && request.Hosts != Agents {
		return grant{}, errs.New(errs.KindMalformedRequest, "invalid chat host selection")
	}
	if len(request.AgentIDs) > 128 || (request.Hosts != Agents && len(request.AgentIDs) != 0) {
		return grant{}, errs.New(errs.KindMalformedRequest, "invalid Agent selection")
	}
	result := grant{
		request: request, revision: authority.Revision, hosts: make(map[string]Host),
		tenants: slices.Clone(authority.TenantIDs),
	}
	result.request.AgentIDs = slices.Clone(request.AgentIDs)
	slices.Sort(result.request.AgentIDs)
	if len(slices.Compact(slices.Clone(result.request.AgentIDs))) != len(result.request.AgentIDs) {
		return grant{}, errs.New(errs.KindMalformedRequest, "duplicate Agent selection")
	}
	for _, host := range authority.Hosts {
		if request.Hosts == All ||
			request.Hosts == Control && host.Kind == Control ||
			request.Hosts == Agents && host.IsAgentHost() && slices.Contains(result.request.AgentIDs, host.ID) {
			result.hosts[host.ID] = host
		}
	}
	if request.Hosts == Agents && len(result.hosts) != len(result.request.AgentIDs) {
		return grant{}, errs.New(errs.KindRequestForbidden, "one or more Agents are outside the operator's grant")
	}
	if request.Hosts == Control && len(result.hosts) != 1 {
		return grant{}, errs.New(errs.KindRequestForbidden, "Controller access is outside the operator's grant")
	}
	policy, normalized, err := resolveHostCommandPolicy(request.Mode, request.HostCommandPolicy, result.hosts)
	if err != nil {
		return grant{}, err
	}
	result.commandReview, result.request.HostCommandPolicy = policy, normalized
	return result, nil
}

func (g grant) authorize(authority Authority, writes bool, hostID string) error {
	if authority.Revision != g.revision ||
		(authority.TenantIDs == nil) != (g.tenants == nil) || !slices.Equal(authority.TenantIDs, g.tenants) ||
		writes && (!authority.CanWrite || g.request.Mode != ReadWrite) {
		return errs.New(errs.KindRequestForbidden, "chat access no longer authorizes this operation")
	}
	for _, expected := range g.hosts {
		if !slices.Contains(authority.Hosts, expected) {
			return errs.New(errs.KindRequestForbidden, "a granted host changed, review chat access before continuing")
		}
	}
	if hostID == "" {
		return nil
	}
	if _, ok := g.hosts[hostID]; ok {
		return nil
	}
	return errs.New(errs.KindRequestForbidden, "host is outside the chat grant")
}
