package composehelper

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"net/netip"
	"time"

	"github.com/AlanD20/groundplane/internal/common/runner"
)

type postgresPrivateBridgeSourceEndpoint struct {
	NetworkID, EndpointID, IPAddress, GlobalIPv6Address string
	Gateway, IPv6Gateway                                string
	IPPrefixLen, GlobalIPv6PrefixLen, GwPriority        int
	Aliases, DNSNames                                   []string
	IPAMConfig                                          *struct {
		IPv4Address, IPv6Address string
		LinkLocalIPs             []string
	}
}

func inspectPostgresPrivateBridgeSource(
	ctx context.Context,
	taskRunner runner.Runner,
	spec PostgresReplicationPrivateBridgeSpec,
	name, networkID, endpointID string,
) (baselineSHA, sourceName string, err error) {
	exact, _, sourceName, err := inspectPostgresPrivateBridgeTopology(
		ctx,
		taskRunner,
		spec,
		name,
		networkID,
		endpointID,
	)
	return exact, sourceName, err
}

func inspectPostgresPrivateBridgeTopology(
	ctx context.Context,
	taskRunner runner.Runner,
	spec PostgresReplicationPrivateBridgeSpec,
	name, networkID, endpointID string,
) (exactSHA, topologySHA, sourceName string, err error) {
	const format = `{"ID":{{json .Id}},"Name":{{json .Name}},"Image":{{json .Image}},"Running":{{json .State.Running}},` +
		`"StartedAt":{{json .State.StartedAt}},"ConfigHash":{{json (index .Config.Labels "com.docker.compose.config-hash")}},` +
		`"Networks":{{json .NetworkSettings.Networks}}}`
	source := spec.Scope.Source
	response, err := runEntryCommand(ctx, taskRunner, runner.RunCmdOpts{Name: DockerExecutable,
		Args: []string{"container", "inspect", "--format", format, source.Target.ContainerID}})
	if err != nil {
		return "", "", "", err
	}
	defer clear(response.Stdout)
	var observed struct {
		ID, Name, Image, ConfigHash string
		Running                     bool
		StartedAt                   time.Time
		Networks                    map[string]postgresPrivateBridgeSourceEndpoint
	}
	if json.Unmarshal(response.Stdout, &observed) != nil || observed.ID != source.Target.ContainerID ||
		observed.Image != source.Target.ImageID ||
		!observed.Running ||
		!observed.StartedAt.Equal(source.Target.StartedAt) ||
		observed.ConfigHash != source.ConfigHash ||
		observed.Name == "" {
		return "", "", "", invalidReplicationProbe()
	}
	privateFound := false
	for network, endpoint := range observed.Networks {
		if network == name || networkID != "" && (network == networkID || endpoint.NetworkID == networkID) {
			if privateFound || endpointID == "" ||
				!matchesAttachedPostgresPrivateBridgeSource(spec, endpoint, networkID, endpointID) {
				return "", "", "", invalidReplicationProbe()
			}
			privateFound = true
			delete(observed.Networks, network)
			continue
		}
		if !separateFromPostgresPrivateBridgeSubnet(endpoint, spec.Subnet) {
			return "", "", "", invalidReplicationProbe()
		}
	}
	if privateFound != (endpointID != "") || len(observed.Networks) == 0 {
		return "", "", "", invalidReplicationProbe()
	}
	raw, err := json.Marshal(observed.Networks)
	if err != nil {
		return "", "", "", err
	}
	digest := sha256.Sum256(raw)
	// Docker allocates new endpoint IDs on restart. Retain the exact
	// digest for forward actions and a second fingerprint for retirement
	// after independently proving the new boot of this same primary.
	for network, endpoint := range observed.Networks {
		endpoint.EndpointID = ""
		observed.Networks[network] = endpoint
	}
	topology, err := json.Marshal(observed.Networks)
	if err != nil {
		return "", "", "", err
	}
	stable := sha256.Sum256(topology)
	return hex.EncodeToString(digest[:]), hex.EncodeToString(stable[:]), observed.Name, nil
}

func separateFromPostgresPrivateBridgeSubnet(endpoint postgresPrivateBridgeSourceEndpoint, subnet netip.Prefix) bool {
	if endpoint.GwPriority < 0 || !validReplicationDockerID(endpoint.NetworkID) ||
		!validReplicationDockerID(endpoint.EndpointID) {
		return false
	}
	if endpoint.IPAddress == "" {
		ip, err := netip.ParseAddr(endpoint.GlobalIPv6Address)
		return err == nil && ip.Is6() && !ip.Is4In6() && !ip.IsUnspecified()
	}
	address, err := netip.ParseAddr(endpoint.IPAddress)
	return err == nil && address.Is4() && endpoint.IPPrefixLen > 0 && endpoint.IPPrefixLen <= 32 &&
		!subnet.Overlaps(netip.PrefixFrom(address, endpoint.IPPrefixLen))
}

func matchesAttachedPostgresPrivateBridgeSource(
	spec PostgresReplicationPrivateBridgeSpec,
	endpoint postgresPrivateBridgeSourceEndpoint,
	networkID, endpointID string,
) bool {
	return endpoint.NetworkID == networkID && endpoint.EndpointID == endpointID &&
		endpoint.IPAddress == spec.SourceAddress.String() &&
		endpoint.GlobalIPv6Address == "" &&
		endpoint.IPPrefixLen == spec.Subnet.Bits() &&
		endpoint.GwPriority == -1 &&
		endpoint.IPAMConfig != nil &&
		endpoint.IPAMConfig.IPv4Address == spec.SourceAddress.String() &&
		endpoint.IPAMConfig.IPv6Address == "" &&
		len(endpoint.IPAMConfig.LinkLocalIPs) == 0
}
