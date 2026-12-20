package composehelper

import (
	"bytes"
	"context"
	"encoding/json"
	"slices"
	"strings"
	"time"

	"github.com/AlanD20/groundplane/internal/common/runner"
)

const (
	maximumPostgresPrivateBridgeContainers = 1024
	postgresPrivateBridgeCensusBatch       = 64
)

type postgresPrivateBridgeContainer struct {
	ID, Image, Name, Mode, ConfigHash string
	Running                           bool
	StartedAt                         time.Time
	Networks                          map[string]struct{ NetworkID, EndpointID, IPAddress, GlobalIPv6Address string }
}

// The daemon's bridge endpoints enumerate attached containers. An independent
// census also excludes dormant container configurations targeting this bridge
// and containers sharing the primary's network namespace.
func inspectPrivateReplicationBridgeConsumers(
	ctx context.Context,
	taskRunner runner.Runner,
	standby PostgresReplicationStandbyInput,
	name, sourceName string,
	running *privatePostgresStandbyInspection,
) error {
	result, err := runEntryCommand(ctx, taskRunner, runner.RunCmdOpts{Name: DockerExecutable,
		Args: []string{"container", "ls", "--all", "--no-trunc", "--quiet"}, CaptureLimitBytes: 128 * 1024})
	if err != nil {
		return err
	}
	defer clear(result.Stdout)
	ids := strings.Fields(string(result.Stdout))
	if len(ids) == 0 || len(ids) > maximumPostgresPrivateBridgeContainers {
		return invalidReplicationProbe()
	}
	slices.Sort(ids)
	for i, id := range ids {
		if !validReplicationDockerID(id) || i > 0 && id == ids[i-1] {
			return invalidReplicationProbe()
		}
	}
	if _, exists := slices.BinarySearch(ids, standby.Scope.Source.Target.ContainerID); !exists {
		return invalidReplicationProbe()
	}
	if running != nil {
		if _, exists := slices.BinarySearch(ids, standby.ContainerID); !exists {
			return invalidReplicationProbe()
		}
	}
	for batch := range slices.Chunk(ids, postgresPrivateBridgeCensusBatch) {
		if err := inspectPostgresPrivateBridgeContainerBatch(ctx, taskRunner, standby, name, sourceName, batch, running); err != nil {
			return err
		}
	}
	return nil
}

func inspectPostgresPrivateBridgeContainerBatch(
	ctx context.Context,
	taskRunner runner.Runner,
	standby PostgresReplicationStandbyInput,
	name, sourceName string,
	ids []string,
	running *privatePostgresStandbyInspection,
) error {
	const format = `{"ID":{{json .Id}},"Name":{{json .Name}},"Image":{{json .Image}},"Mode":{{json .HostConfig.NetworkMode}},` +
		`"Running":{{json .State.Running}},"StartedAt":{{json .State.StartedAt}},"Networks":{{json .NetworkSettings.Networks}},` +
		`"ConfigHash":{{json (index .Config.Labels "com.docker.compose.config-hash")}}}`
	result, err := runEntryCommand(ctx, taskRunner, runner.RunCmdOpts{Name: DockerExecutable,
		Args: append([]string{"container", "inspect", "--format", format}, ids...), CaptureLimitBytes: 256 * 1024})
	if err != nil {
		return err
	}
	defer clear(result.Stdout)
	lines := bytes.Split(bytes.TrimSpace(result.Stdout), []byte{'\n'})
	if len(lines) != len(ids) {
		return invalidReplicationProbe()
	}
	for i, raw := range lines {
		var observed postgresPrivateBridgeContainer
		if json.Unmarshal(raw, &observed) != nil || observed.ID != ids[i] ||
			!matchesPostgresPrivateBridgeContainer(standby, observed, name, sourceName, running) {
			return invalidReplicationProbe()
		}
	}
	return nil
}

func matchesPostgresPrivateBridgeContainer(
	standby PostgresReplicationStandbyInput,
	observed postgresPrivateBridgeContainer,
	name, sourceName string,
	running *privatePostgresStandbyInspection,
) bool {
	target := standby.Scope.Source.Target
	if observed.ID == target.ContainerID && standby.SourceEndpointID != "" {
		endpoint, exists := observed.Networks[name]
		if !exists {
			endpoint, exists = observed.Networks[standby.NetworkID]
		}
		return observed.Name == "/"+sourceName && observed.Image == target.ImageID && observed.Running &&
			observed.StartedAt.Equal(target.StartedAt) && observed.ConfigHash == standby.Scope.Source.ConfigHash &&
			exists && endpoint.NetworkID == standby.NetworkID && endpoint.EndpointID == standby.SourceEndpointID &&
			endpoint.IPAddress == standby.SourceAddress.String() && endpoint.GlobalIPv6Address == ""
	}
	if running != nil && observed.ID == standby.ContainerID {
		endpoint, exists := observed.Networks[name]
		if !exists {
			endpoint, exists = observed.Networks[standby.NetworkID]
		}
		if running.created() || running.cleanlyExited() || running.exited() {
			return observed.Name == "/"+privatePostgresStandbyName(standby) && observed.Image == standby.ImageID &&
				!observed.Running &&
				observed.StartedAt.Equal(running.StartedAt) &&
				len(observed.Networks) == 1 &&
				exists &&
				(endpoint.NetworkID == "" || endpoint.NetworkID == standby.NetworkID) &&
				endpoint.EndpointID == "" &&
				endpoint.IPAddress == "" &&
				endpoint.GlobalIPv6Address == ""
		}
		return observed.Name == "/"+privatePostgresStandbyName(standby) && observed.Image == standby.ImageID &&
			observed.Running &&
			observed.StartedAt.Equal(running.StartedAt) &&
			len(observed.Networks) == 1 &&
			exists &&
			endpoint.NetworkID == running.Endpoint.NetworkID &&
			endpoint.EndpointID == running.Endpoint.EndpointID &&
			endpoint.IPAddress == running.Endpoint.Address.String() &&
			endpoint.GlobalIPv6Address == ""
	}
	if observed.Mode == name || standby.NetworkID != "" && observed.Mode == standby.NetworkID {
		return false
	}
	if donor, shares := strings.CutPrefix(observed.Mode, "container:"); shares {
		donor = strings.TrimPrefix(donor, "/")
		if donor == sourceName || donor != "" && strings.HasPrefix(target.ContainerID, donor) ||
			running != nil &&
				(donor == privatePostgresStandbyName(standby) || donor != "" && strings.HasPrefix(standby.ContainerID, donor)) {
			return false
		}
	}
	for network, endpoint := range observed.Networks {
		if network == name ||
			standby.NetworkID != "" && (network == standby.NetworkID || endpoint.NetworkID == standby.NetworkID) {
			return false
		}
	}
	return true
}
