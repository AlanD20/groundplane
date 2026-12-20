package composehelper

import (
	"context"
	"encoding/json"
	"net/netip"
	"slices"
	"strings"

	"github.com/AlanD20/groundplane/internal/common/backingendpoint"
	"github.com/AlanD20/groundplane/internal/common/networkname"
	"github.com/AlanD20/groundplane/internal/common/runner"
	"github.com/AlanD20/groundplane/internal/infra/docker/pginstancebackup"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"gopkg.in/yaml.v3"
)

type postgresRestoreEndpoint struct {
	dormantPostgresEndpoint
	NetworkID string
	Aliases   []string
}

type postgresRestoreRuntime struct {
	dormantPostgresContainer
	Networks        map[string]*postgresRestoreEndpoint
	RestartCount    int
	SelectedNetwork string `json:"-"`
}

// Docker can omit State.Health while the candidate is Created. Inspect the
// complete State and decode the optional health payload in Go.
const postgresRestoreRuntimeFormat = `{"Id":{{json .Id}},"Image":{{json .Image}},"ImageRef":{{json .Config.Image}},"Labels":{{json .Config.Labels}},` +
	`"State":{{json .State}},"RestartCount":{{json .RestartCount}},"Mounts":{{json .Mounts}},"Network":{{json .HostConfig.NetworkMode}},` +
	`"SandboxID":{{json .NetworkSettings.SandboxID}},"SandboxKey":{{json .NetworkSettings.SandboxKey}},` +
	`"Networks":{{json .NetworkSettings.Networks}},"Ports":{{json .NetworkSettings.Ports}}}`

func (runtime postgresRestoreRuntime) healthStatus() string {
	if runtime.State == nil || runtime.State.Health == nil {
		return ""
	}
	return runtime.State.Health.Status
}

func selectedPostgresRestoreNetwork(
	artifact *agentpb.ComposeArtifact,
	service *agentpb.ComposeService,
) (string, error) {
	var document struct {
		Services map[string]struct {
			Networks map[string]struct {
				Aliases []string `yaml:"aliases"`
			} `yaml:"networks"`
		} `yaml:"services"`
		Networks map[string]struct {
			Name     string `yaml:"name"`
			External bool   `yaml:"external"`
		} `yaml:"networks"`
	}
	if yaml.Unmarshal(artifact.GetCanonicalYaml(), &document) != nil || len(document.Networks) != 1 {
		return "", invalidDormantPostgresRestore()
	}
	attached := document.Services[service.GetComposeName()].Networks
	if len(attached) != 1 {
		return "", invalidDormantPostgresRestore()
	}
	for key, network := range document.Networks {
		settings, exists := attached[key]
		id, hasPrefix := strings.CutPrefix(network.Name, "gp_net_")
		name, err := networkname.New(id)
		if !exists || !network.External || !hasPrefix || err != nil || name != network.Name ||
			!slices.Contains(settings.Aliases, backingendpoint.New(service.GetServiceId())) {
			return "", invalidDormantPostgresRestore()
		}
		return name, nil
	}
	return "", invalidDormantPostgresRestore()
}

func inspectPostgresRestoreRuntime(ctx context.Context, taskRunner runner.Runner, spec dormantPostgresSpec,
	prepared DormantPostgresRestore,
) (postgresRestoreRuntime, error) {
	adopted := pginstancebackup.RestoreCandidateTransfer{
		VolumeID:     prepared.DataVolumeID,
		DockerVolume: prepared.DataDockerName,
		DataDevice:   prepared.DataDevice,
		DataInode:    prepared.DataInode,
	}
	if err := verifyDormantPostgresInode(
		spec.artifact.AuthorizedVolumeDir,
		spec.data.ComposeName,
		adopted,
	); err != nil {
		return postgresRestoreRuntime{}, err
	}
	if err := verifyDormantPostgresManagedVolume(ctx, taskRunner, spec); err != nil {
		return postgresRestoreRuntime{}, err
	}
	if err := verifyPostgresRestoreAttachments(ctx, taskRunner, spec, prepared.ContainerID); err != nil {
		return postgresRestoreRuntime{}, err
	}
	network, err := inspectPostgresRestoreNetwork(ctx, taskRunner, spec)
	if err != nil {
		return postgresRestoreRuntime{}, postgresRestoreCommandError(
			err,
			"Docker could not inspect the reviewed PostgreSQL restore bridge",
		)
	}
	result, err := runEntryCommand(ctx, taskRunner, runner.RunCmdOpts{Name: DockerExecutable,
		Args: []string{"container", "inspect", "--format", postgresRestoreRuntimeFormat, prepared.ContainerID}})
	if err != nil {
		return postgresRestoreRuntime{}, postgresRestoreCommandError(
			err,
			"Docker could not inspect the PostgreSQL restore candidate container",
		)
	}
	defer clear(result.Stdout)
	var observed postgresRestoreRuntime
	if json.Unmarshal(result.Stdout, &observed) != nil || !observed.matchesPrepared(spec, prepared) {
		return postgresRestoreRuntime{}, foreignDormantPostgresRestore()
	}
	observed.SelectedNetwork = network
	if err := verifyDormantPostgresInode(
		spec.artifact.AuthorizedVolumeDir,
		spec.data.ComposeName,
		adopted,
	); err != nil {
		return postgresRestoreRuntime{}, err
	}
	return observed, nil
}

func inspectPostgresRestoreNetwork(
	ctx context.Context,
	taskRunner runner.Runner,
	spec dormantPostgresSpec,
) (string, error) {
	return inspectDirectRestoreNetwork(ctx, taskRunner, spec.network, spec.project, spec.artifact.OwnerId)
}

func inspectDirectRestoreNetwork(
	ctx context.Context,
	taskRunner runner.Runner,
	name, project, environment string,
) (string, error) {
	const format = `{"Id":{{json .Id}},"Name":{{json .Name}},"Driver":{{json .Driver}},"Labels":{{json .Labels}}}`
	result, err := runEntryCommand(ctx, taskRunner, runner.RunCmdOpts{Name: DockerExecutable,
		Args: []string{"network", "inspect", "--format", format, name}})
	if err != nil {
		return "", err
	}
	defer clear(result.Stdout)
	var observed inspectedOwnedNetwork
	if json.Unmarshal(result.Stdout, &observed) != nil || !validOwnedNetworkID(observed.ID) || observed.Name != name ||
		observed.Driver != "bridge" || observed.Labels["com.groundplane.managed"] != "true" || observed.Labels["com.groundplane.kind"] != "network" ||
		observed.Labels["com.groundplane.project-id"] != project || observed.Labels["com.groundplane.environment-id"] != environment ||
		observed.Labels["com.groundplane.tenant-id"] != "" {
		return "", foreignDormantPostgresRestore()
	}
	return observed.ID, nil
}

func (runtime postgresRestoreRuntime) matchesPrepared(spec dormantPostgresSpec, prepared DormantPostgresRestore) bool {
	return runtime.Network == spec.network && runtime.RestartCount == 0 &&
		matchesPostgresRestoreContainer(
			runtime.dormantPostgresContainer,
			spec,
			prepared.ContainerID,
			prepared.ConfigSHA256,
		)
}

func (runtime postgresRestoreRuntime) inactiveNetwork(spec dormantPostgresSpec) bool {
	base := runtime.dormantPostgresContainer
	base.Networks = make(map[string]*dormantPostgresEndpoint, len(runtime.Networks))
	for name, endpoint := range runtime.Networks {
		if endpoint == nil || endpoint.NetworkID != "" && endpoint.NetworkID != runtime.SelectedNetwork {
			return false
		}
		base.Networks[name] = &endpoint.dormantPostgresEndpoint
	}
	return inactivePostgresNetwork(base, spec)
}

func observeStartedPostgres(ctx context.Context, taskRunner runner.Runner, spec dormantPostgresSpec,
	prepared DormantPostgresRestore,
) (StartedPostgresRestore, error) {
	observed, err := inspectPostgresRestoreRuntime(ctx, taskRunner, spec, prepared)
	if err != nil {
		return StartedPostgresRestore{}, err
	}
	return observed.started(spec, prepared)
}

func (runtime postgresRestoreRuntime) started(
	spec dormantPostgresSpec,
	prepared DormantPostgresRestore,
) (StartedPostgresRestore, error) {
	state := runtime.State
	if state == nil || state.Status != "running" || !state.Running || state.Paused || state.Restarting || state.Dead ||
		state.OOMKilled ||
		state.PID <= 0 ||
		state.StartedAt.IsZero() ||
		!state.FinishedAt.IsZero() ||
		state.ExitCode != 0 ||
		len(runtime.Networks) != 1 {
		return StartedPostgresRestore{}, postgresRestoreStartUncertain()
	}
	endpoint := runtime.Networks[spec.network]
	if endpoint == nil || endpoint.NetworkID != runtime.SelectedNetwork || !validOwnedNetworkID(endpoint.EndpointID) ||
		!slices.Contains(endpoint.Aliases, backingendpoint.New(spec.service.GetServiceId())) {
		return StartedPostgresRestore{}, postgresRestoreStartUncertain()
	}
	address, err := netip.ParseAddr(endpoint.IPAddress)
	if err != nil || !address.Is4() || !address.IsGlobalUnicast() {
		return StartedPostgresRestore{}, postgresRestoreStartUncertain()
	}
	for _, bindings := range runtime.Ports {
		if len(bindings) != 0 {
			return StartedPostgresRestore{}, postgresRestoreStartUncertain()
		}
	}
	return StartedPostgresRestore{Prepared: prepared, StartedAt: state.StartedAt, Network: spec.network,
		NetworkID: endpoint.NetworkID, EndpointID: endpoint.EndpointID, Address: address.String()}, nil
}
