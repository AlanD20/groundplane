package composehelper

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"net/netip"
	"slices"
	"strings"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/backingendpoint"
	"github.com/AlanD20/groundplane/internal/common/ipam"
	"github.com/AlanD20/groundplane/internal/common/networkname"
	"github.com/AlanD20/groundplane/internal/common/runner"
)

type postgresAdoptionEndpoint struct {
	DockerID, EndpointID string
	IP                   netip.Addr
	Members              [sha256.Size]byte
}

type postgresAdoptionBridge struct {
	inspectedOwnedNetwork
	Scope      string
	Containers map[string]postgresAdoptionBridgeEndpoint
}

type postgresAdoptionBridgeEndpoint struct{ Name, EndpointID, IPv4Address, IPv6Address string }

type postgresAdoptionBridgeMember struct {
	ID, Name, Mode                       string
	Running, Privileged, PublishAllPorts bool
	PortBindings                         map[string]json.RawMessage
	Networks                             map[string]postgresPrivateBridgeSourceEndpoint
}

func inspectManagedPostgresAdoptionEndpoint(
	ctx context.Context,
	commands runner.Runner,
	prior backingchange.DirectPredecessor,
	subnet netip.Prefix,
) (postgresAdoptionEndpoint, error) {
	var zero postgresAdoptionEndpoint
	name, err := networkname.New(prior.ConsumerNetworkID)
	if err != nil {
		return zero, err
	}
	const capture = 1024 * 1024
	list, err := runEntryCommand(ctx, commands, runner.RunCmdOpts{Name: DockerExecutable, CaptureLimitBytes: capture,
		Args: []string{"network", "inspect", "--format", "{{json .}}", name}})
	defer clear(list.Stdout)
	if err != nil {
		return zero, err
	}
	var network postgresAdoptionBridge
	if len(list.Stdout) >= capture || json.Unmarshal(list.Stdout, &network) != nil ||
		!validPostgresAdoptionBridge(network, prior, name, subnet) {
		return zero, invalidManagedPostgresAdoptionPreflight()
	}
	ids := make([]string, 0, len(network.Containers))
	for id := range network.Containers {
		if !validOwnedNetworkID(id) {
			return zero, invalidManagedPostgresAdoptionPreflight()
		}
		ids = append(ids, id)
	}
	slices.Sort(ids)
	const format = `{"ID":{{json .Id}},"Name":{{json .Name}},"Mode":{{json .HostConfig.NetworkMode}},` +
		`"Running":{{json .State.Running}},"Privileged":{{json .HostConfig.Privileged}},` +
		`"PublishAllPorts":{{json .HostConfig.PublishAllPorts}},"PortBindings":{{json .HostConfig.PortBindings}},` +
		`"Networks":{{json .NetworkSettings.Networks}}}`
	read, err := runEntryCommand(ctx, commands, runner.RunCmdOpts{Name: DockerExecutable, CaptureLimitBytes: capture,
		Args: append([]string{"container", "inspect", "--format", format}, ids...)})
	defer clear(read.Stdout)
	if err != nil {
		return zero, err
	}
	lines := bytes.Split(bytes.TrimSpace(read.Stdout), []byte{'\n'})
	if len(read.Stdout) >= capture || len(lines) != len(ids) {
		return zero, invalidManagedPostgresAdoptionPreflight()
	}
	members := make([]postgresAdoptionBridgeMember, 0, len(ids))
	for i, line := range lines {
		var member postgresAdoptionBridgeMember
		if json.Unmarshal(line, &member) != nil || member.ID != ids[i] {
			return zero, invalidManagedPostgresAdoptionPreflight()
		}
		members = append(members, member)
	}
	return matchPostgresAdoptionEndpoint(network, prior, subnet, members)
}

func validPostgresAdoptionBridge(network postgresAdoptionBridge, prior backingchange.DirectPredecessor, name string,
	subnet netip.Prefix,
) bool {
	const maxBridgeMembers = 384
	labels := network.Labels
	if !validOwnedNetworkID(network.ID) || network.Name != name || network.Scope != "local" ||
		network.Driver != "bridge" ||
		network.EnableIPv6 ||
		network.EnableIPv4 != nil && !*network.EnableIPv4 ||
		network.IPAM.Driver != "default" ||
		len(network.IPAM.Config) != 1 ||
		network.IPAM.Config[0].Subnet != subnet.String() ||
		len(network.Containers) == 0 ||
		len(network.Containers) > maxBridgeMembers ||
		labels["com.groundplane.managed"] != "true" ||
		labels["com.groundplane.kind"] != "network" ||
		labels["com.groundplane.project-id"] != prior.Target.ProjectID ||
		labels["com.groundplane.environment-id"] != prior.Target.EnvironmentID ||
		labels["com.groundplane.tenant-id"] != "" ||
		labels["com.docker.compose.project"] != "gp-"+strings.ToLower(prior.Target.EnvironmentID) {
		return false
	}
	gateway, err := netip.ParseAddr(network.IPAM.Config[0].Gateway)
	return err == nil && gateway.Is4() && gateway == subnet.Addr().Next()
}

func matchPostgresAdoptionEndpoint(
	network postgresAdoptionBridge,
	prior backingchange.DirectPredecessor,
	subnet netip.Prefix,
	members []postgresAdoptionBridgeMember,
) (postgresAdoptionEndpoint, error) {
	var result postgresAdoptionEndpoint
	seen := make(map[string]bool, len(members))
	endpoints := make(map[string]bool, len(members))
	addresses := make(map[netip.Addr]bool, len(members))
	alias := backingendpoint.New(prior.Target.ServiceID)
	if len(members) != len(network.Containers) {
		return result, invalidManagedPostgresAdoptionPreflight()
	}
	for _, member := range members {
		docker, listed := network.Containers[member.ID]
		observed, attached := member.Networks[network.Name]
		prefix, err := netip.ParsePrefix(docker.IPv4Address)
		if !listed || !attached || seen[member.ID] || !member.Running ||
			docker.Name != strings.TrimPrefix(member.Name, "/") ||
			!validOwnedNetworkID(docker.EndpointID) ||
			endpoints[docker.EndpointID] ||
			observed.EndpointID != docker.EndpointID ||
			observed.NetworkID != network.ID ||
			err != nil ||
			prefix.Bits() != subnet.Bits() ||
			observed.IPPrefixLen != subnet.Bits() ||
			prefix.Addr().String() != observed.IPAddress ||
			addresses[prefix.Addr()] ||
			ipam.ValidateUsableIPv4(subnet, prefix.Addr()) != nil ||
			docker.IPv6Address != "" ||
			observed.GlobalIPv6Address != "" {
			return postgresAdoptionEndpoint{}, invalidManagedPostgresAdoptionPreflight()
		}
		seen[member.ID] = true
		endpoints[docker.EndpointID] = true
		addresses[prefix.Addr()] = true
		ownsAlias := slices.Contains(observed.Aliases, alias) || slices.Contains(observed.DNSNames, alias)
		if member.ID == prior.Target.ContainerID {
			if !ownsAlias || member.Mode != network.Name || len(member.Networks) != 1 || member.Privileged ||
				member.PublishAllPorts || len(member.PortBindings) != 0 {
				return postgresAdoptionEndpoint{}, invalidManagedPostgresAdoptionPreflight()
			}
			result = postgresAdoptionEndpoint{DockerID: network.ID, EndpointID: docker.EndpointID, IP: prefix.Addr()}
			continue
		}
		if matchesPostgresRollbackAlias(member.Name, alias) ||
			slices.ContainsFunc(observed.Aliases, func(value string) bool {
				return matchesPostgresRollbackAlias(value, alias)
			}) ||
			slices.ContainsFunc(
				observed.DNSNames,
				func(value string) bool { return matchesPostgresRollbackAlias(value, alias) },
			) {
			return postgresAdoptionEndpoint{}, invalidManagedPostgresAdoptionPreflight()
		}
	}
	if result.DockerID == "" {
		return result, invalidManagedPostgresAdoptionPreflight()
	}
	raw, err := json.Marshal(network.Containers)
	if err != nil {
		return postgresAdoptionEndpoint{}, invalidManagedPostgresAdoptionPreflight()
	}
	result.Members = sha256.Sum256(raw)
	return result, nil
}
