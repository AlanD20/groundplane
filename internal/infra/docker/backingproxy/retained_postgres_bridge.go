package backingproxy

import (
	"context"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/moby/moby/api/types/container"
	"github.com/moby/moby/api/types/network"
	"github.com/moby/moby/client"
)

type retainedPostgresBridgeConfig struct {
	original      backingchange.ManagedPostgresTopology
	stoppedAt     time.Time
	retirement    *backingchange.ManagedPostgresRollbackRetirement
	dormantID     string
	verifyDormant func(context.Context) error
}

func (retained retainedPostgresBridgeConfig) containerID() string {
	if retained.dormantID != "" {
		return retained.dormantID
	}
	return retained.original.Primary.ContainerID
}

func (executor *Executor) attestRetainedPostgresBridgeConfig(
	ctx context.Context,
	selected Selection,
	upstream network.Inspect,
	retained retainedPostgresBridgeConfig,
) error {
	target := retained.original.Primary
	if _, live := upstream.Containers[target.ContainerID]; live {
		return invalidInstalledPostgresTopology()
	}
	result, err := executor.docker.ContainerInspect(ctx, target.ContainerID, client.ContainerInspectOptions{})
	entry := result.Container
	if err != nil || entry.ID != target.ContainerID || entry.Image != target.ImageID || entry.Config == nil ||
		entry.State == nil || entry.HostConfig == nil || entry.NetworkSettings == nil {
		return invalidInstalledPostgresTopology()
	}
	state, host, settings := entry.State, entry.HostConfig, entry.NetworkSettings
	finished, err := time.Parse(time.RFC3339Nano, state.FinishedAt)
	if err != nil || !finished.Equal(retained.stoppedAt) || state.Status != container.StateExited ||
		state.ExitCode != 0 || state.Pid != 0 || state.Running || state.Paused || state.Restarting || state.Dead ||
		host.RestartPolicy != (container.RestartPolicy{Name: container.RestartPolicyDisabled}) || host.PublishAllPorts ||
		len(host.PortBindings) != 0 || settings.SandboxID != "" || settings.SandboxKey != "" ||
		!matchesRuntimeOwnership(entry, selected, Runtime{ServiceID: target.ServiceID, ComposeName: target.ComposeName,
			AppliedPlanID: target.AppliedPlanID, RenderGeneration: target.RenderGeneration, StartedAt: target.StartedAt}) {
		return invalidInstalledPostgresTopology()
	}
	mode := string(host.NetworkMode)
	if retained.retirement != nil {
		if mode != upstream.Name && mode != upstream.ID {
			return invalidInstalledPostgresTopology()
		}
		return executor.attestRetainedPostgresReplicationBridge(ctx, entry, retained)
	}
	endpoint, attached := settings.Networks[upstream.Name]
	if len(settings.Networks) == 0 && !attached {
		return ctx.Err()
	}
	if len(settings.Networks) != 1 || !attached || endpoint == nil ||
		(mode != upstream.Name && mode != upstream.ID) ||
		(endpoint.NetworkID != "" && endpoint.NetworkID != upstream.ID) ||
		endpoint.EndpointID != "" || endpoint.IPAddress.IsValid() || endpoint.GlobalIPv6Address.IsValid() {
		return invalidInstalledPostgresTopology()
	}
	config := endpoint.IPAMConfig
	if config != nil && (config.IPv6Address.IsValid() || len(config.LinkLocalIPs) != 0 ||
		(config.IPv4Address.IsValid() && config.IPv4Address != retained.original.Route.Upstream)) {
		return invalidInstalledPostgresTopology()
	}
	return ctx.Err()
}
