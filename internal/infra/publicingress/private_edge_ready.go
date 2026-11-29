package publicingress

import (
	"context"
	"crypto/rand"
	"net/netip"
	"time"

	"github.com/AlanD20/groundplane/internal/common/ingressexecution"
	"github.com/AlanD20/groundplane/internal/common/jcs"
	"github.com/AlanD20/groundplane/internal/common/runner"
)

func (local *Local) privateEdgePolicy() (PrivateEdgeContainerPolicy, error) {
	configured := local.config.PrivateEdge
	if configured == nil {
		return PrivateEdgeContainerPolicy{}, conflict("private edge is not approved for this Host")
	}
	return PrivateEdgeContainerPolicy{
		HostID:   local.config.HostID,
		Image:    configured.Image,
		BridgeID: local.config.Bridge,
		Binding: PrivateEdgeBinding{
			Listen:    netip.AddrPortFrom(local.config.Relay.Gateway, ingressexecution.PrivateRelayPort),
			CaddyPeer: local.config.Relay.EdgeIP,
			Egress:    configured.Egress,
		},
	}, nil
}

func (local *Local) observePrivateRoutes(
	ctx context.Context,
	wanted Receipt,
	routes []routeOrigin,
	prepared bool,
) error {
	policy, err := local.privateEdgePolicy()
	if err != nil {
		return err
	}
	request := privateEdgeProbeRequest{
		Capture:  wanted,
		Targets:  make([]privateEdgeProbeTarget, 0, len(routes)),
		Prepared: prepared,
	}
	if _, err := rand.Read(request.Nonce[:]); err != nil {
		return err
	}
	for _, route := range routes {
		if route.relay != policy.Binding.Listen || !route.private {
			return conflict("private route differs from the approved edge listener")
		}
		request.Targets = append(request.Targets, privateEdgeProbeTarget{Host: route.host, Path: route.path,
			RouteKey: route.routeKey})
	}
	_, err = local.probeManagedEdge(ctx, policy, request)
	return err
}

func (local *Local) probeManagedEdge(ctx context.Context, policy PrivateEdgeContainerPolicy,
	request privateEdgeProbeRequest,
) (privateEdgeProbeResult, error) {
	var empty privateEdgeProbeResult
	if err := request.validate(); err != nil {
		return empty, err
	}
	raw, err := encodePrivateEdgeProbe(request)
	if err != nil || len(raw) > maxPrivateEdgeProbe {
		return empty, conflict("private edge observation capture exceeds its bound")
	}
	defer clear(raw)
	output, err := local.runManagedEdgeProbe(
		ctx,
		policy,
		PrivateEdgeProbeArgument,
		raw,
		privateEdgeProbeTimeout+7*time.Second,
	)
	if err != nil {
		return empty, err
	}
	result, err := jcs.Decode[privateEdgeProbeResult](output)
	if err != nil || !matchesPrivateEdgeProbeResult(request, result) {
		return empty, conflict("managed edge could not observe the exact private publication")
	}
	return result, nil
}

func (local *Local) runManagedEdgeProbe(ctx context.Context, policy PrivateEdgeContainerPolicy, argument string,
	raw []byte, timeout time.Duration,
) ([]byte, error) {
	before, err := InspectPrivateEdgeContainer(ctx, policy)
	if err != nil {
		return nil, err
	}
	result, err := local.runner.Run(ctx, runner.RunCmdOpts{
		Name: "docker", Args: []string{"--host", hostDockerSocket, "container", "exec", "-i", before.ID,
			privateOriginBinary, argument},
		Stdin: raw, CaptureLimitBytes: 8192, Timeout: timeout,
	})
	if err != nil || result.ExitCode != 0 {
		return nil, conflict("managed edge process could not complete observation")
	}
	after, err := InspectPrivateEdgeContainer(ctx, policy)
	if err != nil || after != before {
		return nil, conflict("managed edge process changed during observation")
	}
	return result.Stdout, nil
}
