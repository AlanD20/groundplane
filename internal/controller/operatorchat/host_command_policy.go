package operatorchat

import (
	"slices"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/operatorhostpolicy"
	"github.com/AlanD20/groundplane/pkg/api"
	"github.com/AlanD20/groundplane/pkg/errs"
)

func (host Host) commandTargetID() string {
	if host.Kind != Control {
		return host.ID
	}
	if host.PlacementID != "" {
		return host.PlacementID
	}
	return host.CommandID
}

func resolveHostCommandPolicy(
	mode string, requested *api.OperatorChatHostCommandPolicy, hosts map[string]Host,
) (operatorhostpolicy.Policy, *api.OperatorChatHostCommandPolicy, error) {
	if requested == nil {
		return operatorhostpolicy.Policy{}, nil, nil
	}
	if mode != ReadWrite {
		return operatorhostpolicy.Policy{}, nil, errs.New(
			errs.KindRequestForbidden, "host command review requires read and write access",
		)
	}
	if len(requested.Rules) > operatorhostpolicy.MaximumEntries ||
		requested.Mode != string(operatorhostpolicy.Ask) && len(hosts) == 0 {
		return operatorhostpolicy.Policy{}, nil, errs.New(
			errs.KindValidationFailed, "host command review requires selected hosts and a bounded rule list",
		)
	}
	entries := make([]operatorhostpolicy.Entry, 0, len(requested.Rules))
	for _, rule := range requested.Rules {
		host, found := hosts[rule.HostID]
		if !found || ids.Validate(ids.KindHost, host.commandTargetID()) != nil {
			return operatorhostpolicy.Policy{}, nil, errs.New(
				errs.KindRequestForbidden, "host command rule targets a host outside the current execution grant",
			)
		}
		entries = append(entries, operatorhostpolicy.Entry{
			HostID:  host.commandTargetID(),
			Command: operatorhostpolicy.Command{Executable: rule.Executable, Args: rule.Args, Script: rule.Script},
		})
	}
	policy, err := operatorhostpolicy.New(operatorhostpolicy.Mode(requested.Mode), entries)
	if err != nil {
		return operatorhostpolicy.Policy{}, nil, err
	}
	if requested.Mode == string(operatorhostpolicy.Ask) || requested.Mode == "" {
		return policy, nil, nil
	}
	return policy, cloneHostCommandPolicy(requested), nil
}

func cloneHostCommandPolicy(value *api.OperatorChatHostCommandPolicy) *api.OperatorChatHostCommandPolicy {
	if value == nil {
		return nil
	}
	copy := *value
	copy.Rules = slices.Clone(value.Rules)
	for index := range copy.Rules {
		copy.Rules[index].Args = slices.Clone(copy.Rules[index].Args)
	}
	return &copy
}

func sameHostCommandPolicy(a, b *api.OperatorChatHostCommandPolicy) bool {
	if a == nil || b == nil {
		return a == b
	}
	return a.Mode == b.Mode && slices.EqualFunc(a.Rules, b.Rules, func(a, b api.OperatorChatHostCommandRule) bool {
		return a.HostID == b.HostID && a.Executable == b.Executable && a.Script == b.Script &&
			slices.Equal(a.Args, b.Args)
	})
}
