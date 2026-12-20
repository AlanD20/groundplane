package backingproxy

import (
	"context"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/ipam"
	"github.com/AlanD20/groundplane/internal/common/networkname"
	"github.com/moby/moby/api/types/container"
	"github.com/moby/moby/client"
)

// ObservePostgresReplicationRollbackTopology verifies the serving route and
// the original that the forward runtime change stopped on its private bridge.
func (executor *Executor) ObservePostgresReplicationRollbackTopology(
	ctx context.Context,
	current, original backingchange.ManagedPostgresTopology,
	stoppedAt time.Time,
	retirement backingchange.ManagedPostgresRollbackRetirement,
) ([]byte, error) {
	intent := retirement.Isolation.Intent
	private := retirement.Private()
	if !matchesPostgresRollbackTopology(current, original, stoppedAt) ||
		intent.Original.Target != original.Primary || intent.Original.Storage != original.PrimaryStorage ||
		intent.Binding.Mode != backingchange.Managed || stoppedAt.Before(retirement.Isolation.ObservedAt) ||
		retirement.Proof.Validate() != nil || retirement.Proof.ID != current.Primary.AppliedPlanID ||
		intent.Effect.Plan.ID != current.Primary.AppliedPlanID {
		return nil, invalidInstalledPostgresTopology()
	}
	if _, err := retirement.Isolation.Reference(); err != nil {
		return nil, invalidInstalledPostgresTopology()
	}
	serving := backingchange.PostgresReplicationEndpoint{
		Network: original.UpstreamNetwork.ID, NetworkID: original.UpstreamNetwork.DockerID,
		EndpointID: original.PrimaryEndpointID, Address: original.Route.Upstream,
	}
	if retirement.Serving() != serving || private.Network == current.ConsumerNetwork.ID ||
		private.NetworkID == current.ConsumerNetwork.DockerID {
		return nil, invalidInstalledPostgresTopology()
	}
	return executor.observeInstalledPostgresTopology(ctx, current, &retainedPostgresBridgeConfig{
		original: original, stoppedAt: stoppedAt, retirement: &retirement,
	})
}

func (executor *Executor) attestRetainedPostgresReplicationBridge(
	ctx context.Context,
	entry container.InspectResponse,
	retained retainedPostgresBridgeConfig,
) error {
	retirement := retained.retirement
	private := retirement.Private()
	name, err := networkname.New(private.Network)
	if err != nil ||
		entry.Config.Labels["com.docker.compose.config-hash"] != retirement.Isolation.Intent.Original.ConfigHash {
		return invalidInstalledPostgresTopology()
	}
	settings := entry.NetworkSettings.Networks
	endpoint := settings[name]
	if len(settings) != 1 || endpoint == nil || endpoint.NetworkID != private.NetworkID ||
		endpoint.EndpointID != "" || endpoint.IPAddress.IsValid() || endpoint.GlobalIPv6Address.IsValid() ||
		endpoint.GwPriority != -1 || endpoint.IPAMConfig == nil || endpoint.IPAMConfig.IPv4Address != private.Address ||
		endpoint.IPAMConfig.IPv6Address.IsValid() || len(endpoint.IPAMConfig.LinkLocalIPs) != 0 {
		return invalidInstalledPostgresTopology()
	}
	result, err := executor.docker.NetworkInspect(ctx, private.NetworkID, client.NetworkInspectOptions{})
	bridge := result.Network
	const gatewayMode = "com.docker.network.bridge.gateway_mode_ipv4"
	if err != nil || bridge.ID != private.NetworkID || bridge.Name != name ||
		bridge.Driver != "bridge" || bridge.Scope != "local" || !bridge.Internal ||
		!bridge.EnableIPv4 || bridge.EnableIPv6 || bridge.Ingress || bridge.ConfigOnly || bridge.ConfigFrom.Network != "" ||
		len(bridge.Options) != 1 || bridge.Options[gatewayMode] != "isolated" || len(bridge.Containers) != 0 ||
		bridge.IPAM.Driver != "default" || len(bridge.IPAM.Options) != 0 || len(bridge.IPAM.Config) != 1 {
		return invalidInstalledPostgresTopology()
	}
	config := bridge.IPAM.Config[0]
	if config.Gateway != config.Subnet.Addr().Next() || config.IPRange.IsValid() || len(config.AuxAddress) != 0 ||
		ipam.ValidateUsableIPv4(config.Subnet, private.Address) != nil {
		return invalidInstalledPostgresTopology()
	}
	target := retained.original.Primary
	labels := bridge.Labels
	if len(labels) != 9 || labels["com.groundplane.managed"] != "true" || labels["com.groundplane.kind"] != "network" ||
		labels["com.groundplane.project-id"] != target.ProjectID || labels["com.groundplane.environment-id"] != target.EnvironmentID ||
		labels["com.groundplane.service-id"] != retained.original.ServiceID || labels["com.groundplane.network-id"] != private.Network ||
		labels["com.groundplane.pg-replication-bridge.plan-sha256"] != retirement.Isolation.Intent.Effect.Plan.SHA256 ||
		ids.Validate(ids.KindTask, labels["com.groundplane.task-id"]) != nil ||
		ids.Validate(ids.KindAttempt, labels["com.groundplane.attempt-id"]) != nil {
		return invalidInstalledPostgresTopology()
	}
	return ctx.Err()
}
