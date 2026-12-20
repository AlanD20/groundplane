package composehelper

import (
	"context"
	"encoding/json"
	"net/netip"
	"strings"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/networkname"
	"github.com/AlanD20/groundplane/internal/common/runner"
)

type postgresWriterFenceSourceView struct {
	ID, Name, Mode, ConfigHash string
	RestartName                string
	RestartRetries             *int
	PublishAll                 bool
	Bindings, Ports            map[string][]postgresWriterFenceHostBinding
	Networks                   map[string]postgresPrivateBridgeSourceEndpoint
}

type postgresWriterFenceHostBinding struct {
	HostIP, HostPort string
}

func readPostgresWriterFenceSource(ctx context.Context, commands runner.Runner, pair postgresReplicationPair,
	serving backingchange.PostgresReplicationEndpoint, state postgresWriterFenceState,
) (string, error) {
	const format = `{"ID":{{json .Id}},"Name":{{json .Name}},"Mode":{{json .HostConfig.NetworkMode}},` +
		`"ConfigHash":{{json (index .Config.Labels "com.docker.compose.config-hash")}},` +
		`"RestartName":{{json .HostConfig.RestartPolicy.Name}},"RestartRetries":{{json .HostConfig.RestartPolicy.MaximumRetryCount}},` +
		`"PublishAll":{{json .HostConfig.PublishAllPorts}},"Bindings":{{json .HostConfig.PortBindings}},` +
		`"Ports":{{json .NetworkSettings.Ports}},"Networks":{{json .NetworkSettings.Networks}}}`
	result, err := runEntryCommand(ctx, commands, runner.RunCmdOpts{Name: DockerExecutable,
		Args: []string{
			"container",
			"inspect",
			"--format",
			format,
			pair.Source.Target.ContainerID,
		}, CaptureLimitBytes: 32 * 1024})
	if err != nil {
		return "", err
	}
	defer clear(result.Stdout)
	var observed postgresWriterFenceSourceView
	if json.Unmarshal(result.Stdout, &observed) != nil ||
		!matchesPostgresWriterFenceSource(observed, pair, serving, state) {
		return "", invalidReplicationProbe()
	}
	return strings.TrimPrefix(observed.Name, "/"), nil
}

func matchesPostgresWriterFenceSource(observed postgresWriterFenceSourceView, pair postgresReplicationPair,
	serving backingchange.PostgresReplicationEndpoint, state postgresWriterFenceState,
) bool {
	policy := backingchange.RestartPolicy{Name: "no"}
	switch state {
	case postgresWriterAttached:
		policy = pair.Source.Target.RestartPolicy
	case postgresWriterAttachedRestartDisabled, postgresWriterPrivateRestartDisabled:
	default:
		return false
	}
	name, err := networkname.New(serving.Network)
	if err != nil || observed.ID != pair.Source.Target.ContainerID || observed.ConfigHash != pair.Source.ConfigHash ||
		observed.RestartName != policy.Name || observed.RestartRetries == nil || *observed.RestartRetries != policy.MaximumRetryCount ||
		!strings.HasPrefix(observed.Name, "/") || len(observed.Name) < 2 || observed.PublishAll ||
		observed.Mode != name && observed.Mode != serving.NetworkID {
		return false
	}
	for _, ports := range []map[string][]postgresWriterFenceHostBinding{observed.Bindings, observed.Ports} {
		for _, bindings := range ports {
			if len(bindings) != 0 {
				return false
			}
		}
	}
	if !matchesPostgresWriterFenceEndpoint(
		observed.Networks,
		pair.Network,
		pair.NetworkID,
		pair.Source.EndpointID,
		pair.Source.Address,
	) {
		return false
	}
	if state == postgresWriterPrivateRestartDisabled {
		return len(observed.Networks) == 1
	}
	return len(observed.Networks) == 2 &&
		matchesPostgresWriterFenceEndpoint(
			observed.Networks,
			name,
			serving.NetworkID,
			serving.EndpointID,
			serving.Address,
		)
}

func matchesPostgresWriterFenceEndpoint(
	networks map[string]postgresPrivateBridgeSourceEndpoint,
	name, id, endpoint string,
	ip netip.Addr,
) bool {
	observed, found := networks[name]
	if !found {
		observed, found = networks[id]
	}
	return found && observed.NetworkID == id && observed.EndpointID == endpoint && observed.IPAddress == ip.String() &&
		observed.GlobalIPv6Address == ""
}

func readPostgresWriterFenceServingNetwork(ctx context.Context, commands runner.Runner, pair postgresReplicationPair,
	serving backingchange.PostgresReplicationWriterFenceBinding, attached bool,
) error {
	const format = `{"ID":{{json .Id}},"Name":{{json .Name}},"Driver":{{json .Driver}},"Internal":{{json .Internal}},"Scope":{{json .Scope}},` +
		`"Labels":{{json .Labels}},"Containers":{{json .Containers}}}`
	endpoint := serving.Serving
	result, err := runEntryCommand(ctx, commands, runner.RunCmdOpts{Name: DockerExecutable,
		Args: []string{"network", "inspect", "--format", format, endpoint.NetworkID}, CaptureLimitBytes: 128 * 1024})
	if err != nil {
		return err
	}
	defer clear(result.Stdout)
	var network struct {
		ID, Name, Driver, Scope string
		Internal                bool
		Labels                  map[string]string
		Containers              map[string]struct{ EndpointID, IPv4Address, IPv6Address string }
	}
	name, err := networkname.New(endpoint.Network)
	if err != nil || json.Unmarshal(result.Stdout, &network) != nil || network.ID != endpoint.NetworkID ||
		network.Name != name || network.Driver != "bridge" || network.Scope != "local" ||
		serving.Mode == backingchange.Managed && !network.Internal ||
		network.Labels["com.groundplane.managed"] != "true" || network.Labels["com.groundplane.kind"] != "network" ||
		network.Labels["com.groundplane.project-id"] != pair.Plan.BackingProject ||
		network.Labels["com.groundplane.environment-id"] != pair.Plan.Environment || network.Labels["com.groundplane.tenant-id"] != "" {
		return invalidReplicationProbe()
	}
	old, exists := network.Containers[pair.Source.Target.ContainerID]
	if !attached && !exists {
		return nil
	}
	address, err := netip.ParsePrefix(old.IPv4Address)
	if !attached || !exists || err != nil || address.Addr() != endpoint.Address ||
		old.EndpointID != endpoint.EndpointID ||
		old.IPv6Address != "" {
		return invalidReplicationProbe()
	}
	return nil
}
