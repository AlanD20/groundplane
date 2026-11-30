package publicingressauthority

import (
	"context"

	"github.com/AlanD20/groundplane/internal/infra/etcd/blueprints"
	"github.com/AlanD20/groundplane/internal/infra/etcd/environmentqueries"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	storage "github.com/AlanD20/groundplane/internal/infra/etcd/publicingress"
)

// protectTunnelHostnames resolves operator-declared provider ownership from
// every current Environment desired head. The Host claim transaction carries
// the shared generation fence, so a concurrent Tunnel declaration cannot race
// this fixed-revision inventory and acquire the same hostname.
func (authority *Authority) protectTunnelHostnames(
	ctx context.Context,
	environments map[string]keyvalue.Versioned[environmentqueries.DeclaredResources],
	hostnames map[string]struct{},
	revision int64,
) (keyvalue.Condition, error) {
	if len(hostnames) == 0 {
		return keyvalue.Condition{}, nil
	}
	generation, err := storage.HostnameClaimGenerationCondition(ctx, authority.store, revision)
	if err != nil {
		return keyvalue.Condition{}, err
	}
	for environmentID, declared := range environments {
		desired, found, err := blueprints.ReadCurrentDesiredInput(
			ctx,
			authority.store,
			environmentID,
			revision,
		)
		if err != nil {
			return keyvalue.Condition{}, err
		}
		if !found || desired.Revision != declared.Revision || desired.ReadRevision != revision {
			return keyvalue.Condition{}, incomplete("public ingress Tunnel hostname authority is incomplete")
		}
		tunnel, err := storage.TunnelAuthorityFromDesired(desired.Record.Input)
		if err != nil {
			return keyvalue.Condition{}, err
		}
		if err := checkTunnelHostnames(tunnel, hostnames); err != nil {
			return keyvalue.Condition{}, err
		}
	}
	return generation, nil
}

func checkTunnelHostnames(
	tunnel storage.TunnelHostnameAuthority,
	hostnames map[string]struct{},
) error {
	if !tunnel.Enabled {
		return nil
	}
	if tunnel.Hostnames == nil {
		return conflict(
			"declare the enabled Tunnel's exact public hostnames before combining it with Host public ingress",
		)
	}
	for _, hostname := range *tunnel.Hostnames {
		if _, selected := hostnames[hostname]; selected {
			return conflict("the public hostname is already assigned to an Environment Tunnel")
		}
	}
	return nil
}
