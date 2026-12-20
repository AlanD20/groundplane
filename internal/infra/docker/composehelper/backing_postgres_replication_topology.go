package composehelper

import (
	"context"
	"encoding/json"
	"net/netip"
	"path"
	"slices"
	"strings"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/postgres16protocol"
	"github.com/AlanD20/groundplane/internal/common/runner"
)

func readPostgresRuntimeSocketMount(ctx context.Context, commands runner.Runner, target backingchange.FenceTarget,
	configHash string,
) (postgres16protocol.SocketVolume, error) {
	var zero postgres16protocol.SocketVolume
	const format = `{"Id":{{json .Id}},"Image":{{json .Image}},"ConfigHash":{{json (index .Config.Labels "com.docker.compose.config-hash")}},` +
		`"Running":{{json .State.Running}},"StartedAt":{{json .State.StartedAt}},"Mounts":{{json .Mounts}}}`
	result, err := runEntryCommand(ctx, commands, runner.RunCmdOpts{Name: DockerExecutable,
		Args: []string{"container", "inspect", "--format", format, target.ContainerID}})
	if err != nil {
		return zero, err
	}
	defer clear(result.Stdout)
	var observed struct {
		ID, Image, ConfigHash string
		Running               bool
		StartedAt             time.Time
		Mounts                []dormantPostgresMount
	}
	if json.Unmarshal(result.Stdout, &observed) != nil || observed.ID != target.ContainerID ||
		observed.Image != target.ImageID ||
		!observed.Running ||
		!observed.StartedAt.Equal(target.StartedAt) ||
		configHash != "" && observed.ConfigHash != configHash {
		return zero, invalidReplicationProbe()
	}
	return postgresSocketFromRuntimeMounts(target, observed.Mounts)
}

func inspectPostgresReplicationSocketVolumeWithSeed(
	ctx context.Context,
	taskRunner runner.Runner,
	target backingchange.FenceTarget,
	socket postgres16protocol.SocketVolume,
	seedWorkerID string,
) error {
	const format = `{"Name":{{json .Name}},"Driver":{{json .Driver}},"Scope":{{json .Scope}},"Options":{{json .Options}},"Labels":{{json .Labels}}}`
	result, err := runEntryCommand(ctx, taskRunner, runner.RunCmdOpts{Name: DockerExecutable,
		Args: []string{"volume", "inspect", "--format", format, socket.DockerName()}})
	if err != nil {
		return err
	}
	defer clear(result.Stdout)
	var observed struct {
		Name, Driver, Scope string
		Options, Labels     map[string]string
	}
	if json.Unmarshal(result.Stdout, &observed) != nil || observed.Name != socket.DockerName() ||
		observed.Driver != "local" ||
		observed.Scope != "local" ||
		len(observed.Options) != 0 ||
		!socket.MatchesDockerLabels(observed.Labels) {
		return invalidReplicationProbe()
	}
	result, err = runEntryCommand(ctx, taskRunner, runner.RunCmdOpts{Name: DockerExecutable,
		Args: []string{
			"container",
			"ls",
			"--all",
			"--no-trunc",
			"--filter",
			"volume=" + socket.DockerName(),
			"--format",
			"{{.ID}}",
		}})
	if err != nil {
		return err
	}
	defer clear(result.Stdout)
	if !matchesPostgresReplicationSocketUsers(string(result.Stdout), target.ContainerID, seedWorkerID) {
		return invalidReplicationProbe()
	}
	return nil
}

func postgresSocketFromRuntimeMounts(
	target backingchange.FenceTarget,
	mounts []dormantPostgresMount,
) (postgres16protocol.SocketVolume, error) {
	var socket postgres16protocol.SocketVolume
	expected := postgres16protocol.SocketDirectory
	for _, mount := range mounts {
		observed := path.Clean(mount.Destination)
		if observed == "/" || strings.HasPrefix(observed, expected+"/") || strings.HasPrefix(expected, observed+"/") {
			return postgres16protocol.SocketVolume{}, invalidReplicationProbe()
		}
		if observed == expected {
			if socket.ServiceID != "" || mount.Destination != expected || mount.Type != "volume" || !mount.Writable {
				return postgres16protocol.SocketVolume{}, invalidReplicationProbe()
			}
			var err error
			socket, err = postgres16protocol.OpenSocketVolumeName(
				target.EnvironmentID,
				target.ServiceID,
				target.DataVolumeID,
				mount.Name,
			)
			if err != nil {
				return postgres16protocol.SocketVolume{}, invalidReplicationProbe()
			}
		}
	}
	if socket.ServiceID == "" {
		return postgres16protocol.SocketVolume{}, invalidReplicationProbe()
	}
	return socket, nil
}

func matchesPostgresReplicationSocketUsers(list, sourceID, seedWorkerID string) bool {
	users := strings.Fields(list)
	if !slices.Contains(users, sourceID) {
		return false
	}
	if seedWorkerID == "" {
		return len(users) == 1
	}
	return validReplicationDockerID(seedWorkerID) && seedWorkerID != sourceID && len(users) == 2 &&
		slices.Contains(users, seedWorkerID)
}

func validatePostgresReplicationNetwork(
	raw []byte,
	input postgresReplicationPair,
	network string,
	candidateExited bool,
) error {
	var observed struct {
		ID         string
		Name       string
		Internal   bool
		Driver     string
		Labels     map[string]string
		Options    map[string]string
		Containers map[string]struct {
			EndpointID  string
			IPv4Address string
		}
	}
	runtimes := []PostgresReplicationRuntime{input.Source}
	if !candidateExited {
		runtimes = append(runtimes, input.Candidate)
	}
	if json.Unmarshal(raw, &observed) != nil || observed.ID != input.NetworkID || observed.Name != network ||
		!observed.Internal ||
		observed.Driver != "bridge" ||
		observed.Labels["com.groundplane.managed"] != "true" ||
		observed.Labels["com.groundplane.kind"] != "network" ||
		observed.Labels["com.groundplane.project-id"] != input.Plan.BackingProject ||
		observed.Labels["com.groundplane.environment-id"] != input.Plan.Environment ||
		observed.Labels["com.groundplane.tenant-id"] != "" ||
		len(observed.Containers) != len(runtimes) ||
		!isolatedPostgresPrivateBridge(observed.Options) {
		return invalidReplicationProbe()
	}
	for _, runtime := range runtimes {
		endpoint := observed.Containers[runtime.Target.ContainerID]
		address, err := netip.ParsePrefix(endpoint.IPv4Address)
		if err != nil || address.Addr() != runtime.Address || endpoint.EndpointID != runtime.EndpointID {
			return invalidReplicationProbe()
		}
	}
	return nil
}

func inspectPostgresReplicationSourceEndpoint(
	ctx context.Context,
	taskRunner runner.Runner,
	runtime PostgresReplicationRuntime,
	network, networkID string,
) error {
	const format = `{"Id":{{json .Id}},"ConfigHash":{{json (index .Config.Labels "com.docker.compose.config-hash")}},` +
		`"Networks":{{json .NetworkSettings.Networks}}}`
	result, err := runEntryCommand(ctx, taskRunner, runner.RunCmdOpts{Name: DockerExecutable,
		Args: []string{"container", "inspect", "--format", format, runtime.Target.ContainerID}})
	if err != nil {
		return err
	}
	defer clear(result.Stdout)
	var observed struct {
		ID, ConfigHash string
		Networks       map[string]struct{ NetworkID, EndpointID, IPAddress string }
	}
	if json.Unmarshal(result.Stdout, &observed) != nil || observed.ID != runtime.Target.ContainerID ||
		observed.ConfigHash != runtime.ConfigHash {
		return invalidReplicationProbe()
	}
	endpoint := observed.Networks[network]
	if endpoint.NetworkID != networkID || endpoint.EndpointID != runtime.EndpointID ||
		endpoint.IPAddress != runtime.Address.String() {
		return invalidReplicationProbe()
	}
	return nil
}
