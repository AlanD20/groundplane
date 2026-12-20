package backingprovision

import (
	"path/filepath"
	"slices"
	"strconv"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/backingendpoint"
	"github.com/AlanD20/groundplane/internal/common/postgres16protocol"
	"github.com/AlanD20/groundplane/internal/common/serviceproxy"
	"github.com/AlanD20/groundplane/proto/agentpb"
	composetypes "github.com/compose-spec/compose-go/v2/types"
	"gopkg.in/yaml.v3"
)

func (input ManagedPostgresProvision) validateComposeTopology(artifact *agentpb.ComposeArtifact,
	consumer, upstream, primaryName, proxyName, envFile, toolsImage string,
) error {
	type envFileRef struct {
		Path     string `yaml:"path"`
		Required *bool  `yaml:"required"`
		Format   string `yaml:"format"`
	}
	type mountRef struct {
		Type     string                            `yaml:"type"`
		Source   string                            `yaml:"source"`
		Target   string                            `yaml:"target"`
		ReadOnly bool                              `yaml:"read_only"`
		Volume   *composetypes.ServiceVolumeVolume `yaml:"volume"`
		Bind     *struct {
			CreateHostPath *bool `yaml:"create_host_path"`
		} `yaml:"bind"`
	}
	type service struct {
		Image        string                                        `yaml:"image"`
		Networks     map[string]*composetypes.ServiceNetworkConfig `yaml:"networks"`
		Environment  map[string]*string                            `yaml:"environment"`
		EnvFiles     []envFileRef                                  `yaml:"env_file"`
		Volumes      []mountRef                                    `yaml:"volumes"`
		Configs      []composetypes.ServiceConfigObjConfig         `yaml:"configs"`
		Command      []string                                      `yaml:"command"`
		Expose       composetypes.StringOrNumberList               `yaml:"expose"`
		Ports        []composetypes.ServicePortConfig              `yaml:"ports"`
		PullPolicy   string                                        `yaml:"pull_policy"`
		Restart      string                                        `yaml:"restart"`
		Privileged   bool                                          `yaml:"privileged"`
		NetworkMode  string                                        `yaml:"network_mode"`
		PID          string                                        `yaml:"pid"`
		Ipc          string                                        `yaml:"ipc"`
		ExtraHosts   []string                                      `yaml:"extra_hosts"`
		Links        []string                                      `yaml:"links"`
		VolumeSource []string                                      `yaml:"volumes_from"`
	}
	var document struct {
		Services map[string]service                      `yaml:"services"`
		Networks map[string]composetypes.NetworkConfig   `yaml:"networks"`
		Volumes  map[string]composetypes.VolumeConfig    `yaml:"volumes"`
		Configs  map[string]composetypes.ConfigObjConfig `yaml:"configs"`
	}
	if consumer == "" || upstream == "" || consumer == upstream ||
		yaml.Unmarshal(artifact.CanonicalYaml, &document) != nil ||
		len(document.Services) != 2 ||
		len(document.Networks) != 2 ||
		len(document.Configs) != 1 {
		return invalidManagedPostgresProvision()
	}
	for _, owned := range artifact.Networks {
		network := document.Networks[owned.ComposeName]
		isUpstream := owned.NetworkId == input.UpstreamID
		expected := input.ConsumerSubnet
		if isUpstream {
			expected = input.UpstreamSubnet
		}
		if network.Name != owned.DockerName || bool(network.External) ||
			network.Internal != (isUpstream || input.ConsumerInternal) ||
			network.Driver != "bridge" ||
			len(network.DriverOpts) != 0 ||
			network.EnableIPv6 != nil && *network.EnableIPv6 ||
			len(network.Ipam.Config) != 1 ||
			network.Ipam.Config[0] == nil ||
			network.Ipam.Config[0].Subnet != expected.String() ||
			network.Ipam.Config[0].Gateway != expected.Addr().Next().String() ||
			network.Ipam.Config[0].IPRange != "" ||
			len(network.Ipam.Config[0].AuxiliaryAddresses) != 0 {
			return invalidManagedPostgresProvision()
		}
	}
	for _, svc := range document.Services {
		if svc.Privileged || svc.NetworkMode != "" || svc.PID != "" || svc.Ipc != "" || len(svc.Environment) != 0 ||
			len(svc.ExtraHosts) != 0 || len(svc.Links) != 0 || len(svc.VolumeSource) != 0 || len(svc.Ports) != 0 ||
			svc.PullPolicy != "never" || svc.Restart != "unless-stopped" {
			return invalidManagedPostgresProvision()
		}
	}
	primary, proxy := document.Services[primaryName], document.Services[proxyName]
	primaryUpstream, proxyUpstream, proxyConsumer := primary.Networks[upstream], proxy.Networks[upstream], proxy.Networks[consumer]
	if primary.Image != input.PrimaryImageID || proxy.Image != input.ProxyImageID ||
		len(
			primary.Networks,
		) != 1 || primaryUpstream == nil || primaryUpstream.Ipv4Address != input.Route.Upstream.String() ||
		primaryUpstream.Ipv6Address != "" || len(primaryUpstream.Aliases) != 0 ||
		len(proxy.Networks) != 2 || proxyUpstream == nil || proxyUpstream.Ipv4Address != input.ProxyIP.String() ||
		proxyUpstream.Ipv6Address != "" || len(proxyUpstream.Aliases) != 0 || proxyConsumer == nil ||
		proxyConsumer.Ipv4Address != "" || proxyConsumer.Ipv6Address != "" ||
		!slices.Equal(proxyConsumer.Aliases, []string{backingendpoint.New(input.ServiceID)}) ||
		len(
			primary.EnvFiles,
		) != 1 || primary.EnvFiles[0].Path != filepath.Join(artifact.AuthorizedVolumeDir, envFile) ||
		primary.EnvFiles[0].Required != nil && !*primary.EnvFiles[0].Required || primary.EnvFiles[0].Format != "" ||
		len(primary.Configs) != 0 || len(proxy.EnvFiles) != 0 || len(proxy.Volumes) != 0 ||
		len(primary.Volumes) != 3 || len(document.Volumes) != 2 ||
		!slices.Equal(proxy.Expose, []string{strconv.Itoa(int(backingchange.ManagedPostgresPort))}) {
		return invalidManagedPostgresProvision()
	}
	data := artifact.Volumes[0]
	volume := document.Volumes[data.ComposeName]
	if volume.Name != data.DockerName || volume.Driver != "local" || bool(volume.External) ||
		len(volume.DriverOpts) != 3 || volume.DriverOpts["type"] != "none" || volume.DriverOpts["o"] != "bind" ||
		volume.DriverOpts["device"] != filepath.Join(artifact.AuthorizedVolumeDir, data.ComposeName) {
		return invalidManagedPostgresProvision()
	}
	toolsDirectory, err := postgres16protocol.ToolsDirectory(toolsImage)
	if err != nil {
		return err
	}
	dataMounts, toolsMounts := 0, 0
	for _, mount := range primary.Volumes {
		switch {
		case mount.Source == data.ComposeName && mount.Target == backingchange.Postgres.DataPath() &&
			mount.Type == composetypes.VolumeTypeVolume && !mount.ReadOnly && mount.Volume != nil &&
			mount.Volume.NoCopy && mount.Volume.Subpath == "":
			dataMounts++
		case mount.Source == toolsDirectory && mount.Target == postgres16protocol.HelperDirectoryPath &&
			mount.Type == composetypes.VolumeTypeBind && mount.ReadOnly && mount.Bind != nil &&
			mount.Bind.CreateHostPath != nil && !*mount.Bind.CreateHostPath:
			toolsMounts++
		case mount.Source == postgres16protocol.SocketVolumeComposeName && mount.Target == postgres16protocol.SocketDirectory:
			// The shared PostgreSQL socket validator checks the exact mount.
		default:
			return invalidManagedPostgresProvision()
		}
	}
	if dataMounts != 1 || toolsMounts != 1 {
		return invalidManagedPostgresProvision()
	}
	manifest, err := backingendpoint.RenderManagedProxy(input.Route.ReleaseID, input.Route.Generation,
		backingchange.ManagedPostgresPort, input.Route.Upstream)
	if err != nil {
		return err
	}
	source, err := serviceproxy.PrepareRuntimeSource(serviceproxy.Envoy, manifest)
	if err != nil {
		return err
	}
	config := document.Configs[proxyName]
	if !slices.Equal(proxy.Command, []string{"sh", "-ec", source.Startup}) || len(proxy.Configs) != 1 ||
		proxy.Configs[0].Source != proxyName || proxy.Configs[0].Target != source.Path ||
		config.Content != string(
			source.Content,
		) || config.File != "" || config.Environment != "" || bool(config.External) {
		return invalidManagedPostgresProvision()
	}
	return nil
}
