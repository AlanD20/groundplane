package composehelper

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"net/netip"
	"strings"
	"time"

	"github.com/AlanD20/groundplane/internal/common/postgres16protocol"
	"github.com/AlanD20/groundplane/internal/common/runner"
)

type dormantPostgresMount struct {
	Type        string `json:"Type"`
	Name        string `json:"Name"`
	Source      string `json:"Source"`
	Destination string `json:"Destination"`
	Writable    bool   `json:"RW"`
}

type dormantPostgresState struct {
	Status     string
	Running    bool
	Paused     bool
	Restarting bool
	OOMKilled  bool
	Dead       bool
	PID        int
	ExitCode   int
	StartedAt  time.Time
	FinishedAt time.Time
	Health     *struct {
		Status string
	}
}

type dormantPostgresEndpoint struct {
	NetworkID           string
	EndpointID          string
	IPAddress           string
	IPPrefixLen         int
	GlobalIPv6Address   string
	GlobalIPv6PrefixLen int
	IPAMConfig          *struct {
		IPv4Address  string
		IPv6Address  string
		LinkLocalIPs []string
	}
}

type dormantPostgresAttachment struct {
	address  netip.Addr
	dockerID string
}

func (endpoint *dormantPostgresEndpoint) isInactive(expected dormantPostgresAttachment) bool {
	if endpoint == nil || endpoint.EndpointID != "" || endpoint.IPPrefixLen != 0 ||
		endpoint.GlobalIPv6Address != "" || endpoint.GlobalIPv6PrefixLen != 0 ||
		(endpoint.NetworkID != "" && endpoint.NetworkID != expected.dockerID) {
		return false
	}
	var configured string
	if endpoint.IPAMConfig != nil {
		configured = endpoint.IPAMConfig.IPv4Address
		if endpoint.IPAMConfig.IPv6Address != "" || len(endpoint.IPAMConfig.LinkLocalIPs) != 0 ||
			(configured != "" && (!expected.address.Is4() || configured != expected.address.String())) {
			return false
		}
	}
	// A Docker readback can echo the approved static address before or
	// after joining its sandbox, but a live endpoint has an ID or prefix.
	return endpoint.IPAddress == "" || expected.address.Is4() && endpoint.IPAddress == configured &&
		endpoint.IPAddress == expected.address.String()
}

func inactivePostgresAttachments(
	container dormantPostgresContainer,
	expected map[string]dormantPostgresAttachment,
) bool {
	if container.SandboxID != "" || container.SandboxKey != "" {
		return false
	}
	if _, ok := expected[container.Network]; !ok {
		return false
	}
	for name, endpoint := range container.Networks {
		attachment, ok := expected[name]
		if !ok || !endpoint.isInactive(attachment) {
			return false
		}
	}
	for _, binding := range container.Ports {
		if len(binding) != 0 {
			return false
		}
	}
	return true
}

type dormantPostgresContainer struct {
	ID         string `json:"Id"`
	Image      string
	ImageRef   string
	Labels     map[string]string
	State      *dormantPostgresState
	Mounts     []dormantPostgresMount
	Network    string
	SandboxID  string
	SandboxKey string
	Networks   map[string]*dormantPostgresEndpoint
	Ports      map[string][]struct{}
}

func listDormantPostgresContainers(
	ctx context.Context,
	taskRunner runner.Runner,
	spec dormantPostgresSpec,
) ([]string, error) {
	return listDormantDatabaseContainers(ctx, taskRunner, spec.artifact.ProjectName, spec.service.ComposeName)
}

func listDormantDatabaseContainers(
	ctx context.Context,
	taskRunner runner.Runner,
	project, service string,
) ([]string, error) {
	result, err := runEntryCommand(ctx, taskRunner, runner.RunCmdOpts{Name: DockerExecutable,
		Args: []string{"container", "ls", "--all", "--quiet", "--no-trunc",
			"--filter=label=com.docker.compose.project=" + project,
			"--filter=label=com.docker.compose.service=" + service}})
	if err != nil {
		return nil, err
	}
	defer clear(result.Stdout)
	ids := strings.Fields(string(result.Stdout))
	if len(ids) > 1 || len(ids) == 1 && !validComponentContainerID(ids[0]) {
		return nil, foreignDormantPostgresRestore()
	}
	return ids, nil
}

func verifyDormantPostgresImage(ctx context.Context, taskRunner runner.Runner, spec dormantPostgresSpec) error {
	return verifyDormantDatabaseImage(ctx, taskRunner, spec.service.ImageReference, spec.image)
}

func verifyDormantDatabaseImage(ctx context.Context, taskRunner runner.Runner, reference, image string) error {
	result, err := runEntryCommand(ctx, taskRunner, runner.RunCmdOpts{Name: DockerExecutable,
		Args: []string{"image", "inspect", "--format", "{{.Id}}", reference}})
	if err != nil {
		return err
	}
	defer clear(result.Stdout)
	if strings.TrimSpace(string(result.Stdout)) != image {
		return foreignDormantPostgresRestore()
	}
	return nil
}

func verifyDormantPostgresContainer(ctx context.Context, taskRunner runner.Runner, spec dormantPostgresSpec, id string,
	hash [sha256.Size]byte,
) error {
	const format = `{"Id":{{json .Id}},"Image":{{json .Image}},"ImageRef":{{json .Config.Image}},"Labels":{{json .Config.Labels}},` +
		`"State":{{json .State}},"Mounts":{{json .Mounts}},"Network":{{json .HostConfig.NetworkMode}},` +
		`"SandboxID":{{json .NetworkSettings.SandboxID}},"SandboxKey":{{json .NetworkSettings.SandboxKey}},` +
		`"Networks":{{json .NetworkSettings.Networks}},"Ports":{{json .NetworkSettings.Ports}}}`
	result, err := runEntryCommand(ctx, taskRunner, runner.RunCmdOpts{Name: DockerExecutable,
		Args: []string{"container", "inspect", "--format", format, id}})
	if err != nil {
		return err
	}
	defer clear(result.Stdout)
	var observed dormantPostgresContainer
	if json.Unmarshal(result.Stdout, &observed) != nil || !matchesDormantPostgresContainer(observed, spec, id, hash) {
		return foreignDormantPostgresRestore()
	}
	if err := verifyPostgresAdditionalVolumeAttachments(ctx, taskRunner, spec, id); err != nil {
		return err
	}
	return verifyDormantPostgresManagedVolume(ctx, taskRunner, spec)
}

func matchesDormantPostgresContainer(
	container dormantPostgresContainer,
	spec dormantPostgresSpec,
	id string,
	hash [sha256.Size]byte,
) bool {
	return neverStartedPostgres(container.State) && inactivePostgresNetwork(container, spec) &&
		matchesPostgresRestoreContainer(container, spec, id, hash)
}

func matchesPostgresRestoreContainer(
	container dormantPostgresContainer,
	spec dormantPostgresSpec,
	id string,
	hash [sha256.Size]byte,
) bool {
	if container.ID != id || container.Image != spec.image || container.ImageRef != spec.service.ImageReference ||
		container.Labels["com.docker.compose.config-hash"] != hex.EncodeToString(hash[:]) ||
		container.Labels["com.docker.compose.project"] != spec.artifact.ProjectName ||
		container.Labels["com.docker.compose.service"] != spec.service.ComposeName ||
		!hasAllExpectedLabels(container.Labels, spec.service.ExpectedLabels) {
		return false
	}
	want := map[string]dormantPostgresMount{
		postgresRestoreDataTarget:              {Type: "volume", Name: spec.data.DockerName, Writable: true},
		postgres16protocol.SocketDirectory:     {Type: "volume", Name: spec.socket.DockerName(), Writable: true},
		postgres16protocol.HelperDirectoryPath: {Type: "bind", Source: spec.tools},
	}
	for _, mount := range spec.additionalVolumes {
		want[mount.Target] = dormantPostgresMount{
			Type:     "volume",
			Name:     mount.Volume.GetDockerName(),
			Writable: !mount.ReadOnly,
		}
	}
	if len(container.Mounts) != len(want) {
		return false
	}
	for _, mount := range container.Mounts {
		expected, ok := want[mount.Destination]
		if !ok || mount.Type != expected.Type || mount.Name != expected.Name || mount.Writable != expected.Writable ||
			expected.Source != "" && mount.Source != expected.Source {
			return false
		}
		delete(want, mount.Destination)
	}
	return true
}

func neverStartedPostgres(state *dormantPostgresState) bool {
	return state != nil && state.Status == "created" && !state.Running && !state.Paused && !state.Restarting &&
		!state.Dead &&
		!state.OOMKilled &&
		state.PID == 0 &&
		state.ExitCode == 0 &&
		state.StartedAt.IsZero() &&
		state.FinishedAt.IsZero()
}

func inactivePostgresNetwork(container dormantPostgresContainer, spec dormantPostgresSpec) bool {
	if container.SandboxID != "" || container.SandboxKey != "" || spec.network == "" ||
		container.Network != spec.network || len(container.Networks) > 1 {
		return false
	}
	for name, endpoint := range container.Networks {
		if name != container.Network || endpoint == nil || endpoint.EndpointID != "" || endpoint.IPAddress != "" ||
			endpoint.GlobalIPv6Address != "" {
			return false
		}
	}
	for _, binding := range container.Ports {
		if len(binding) != 0 {
			return false
		}
	}
	return true
}
