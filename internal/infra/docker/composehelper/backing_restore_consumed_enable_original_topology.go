package composehelper

import (
	"bytes"
	"context"
	"encoding/json"
	"slices"
	"strings"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/backingendpoint"
	"github.com/AlanD20/groundplane/internal/common/runner"
	"github.com/AlanD20/groundplane/internal/common/workloadimage"
	"github.com/AlanD20/groundplane/internal/infra/docker/backingfence"
)

func inspectPostgresConsumedEnableOriginalTopology(
	ctx context.Context,
	commands runner.Runner,
	prior backingchange.DirectPredecessor,
	observer postgresRollbackObserver,
	network, networkID, socket string,
	active *backingfence.PostgresRollbackStartedOriginal,
) error {
	target := prior.Target
	volume, err := readPostgresRollbackVolume(ctx, commands, prior.AuthorizedVolumeDirectory, target.DataVolumeKey,
		"gp_vol_"+strings.ToLower(target.DataVolumeID))
	if err != nil {
		return err
	}
	list, err := runEntryCommand(ctx, commands, runner.RunCmdOpts{Name: DockerExecutable,
		Args: []string{"container", "ls", "--all", "--quiet", "--no-trunc"}})
	if err != nil {
		return err
	}
	defer clear(list.Stdout)
	ids := strings.Fields(string(list.Stdout))
	if len(ids) < 2 || len(ids) > 384 ||
		slices.ContainsFunc(ids, func(id string) bool { return !workloadimage.LocalIDValid("sha256:" + id) }) {
		return invalidPostgresConsumedEnableOriginal()
	}
	const format = `{"ID":{{json .Id}},"Name":{{json .Name}},"AgentID":{{json (index .Config.Labels "com.groundplane.agent-id")}},` +
		`"Hostname":{{json .Config.Hostname}},"Image":{{json .Config.Image}},"Mode":{{json .HostConfig.NetworkMode}},"Running":{{json .State.Running}},` +
		`"Kind":{{json (index .Config.Labels "com.groundplane.kind")}},"Managed":{{json (index .Config.Labels "com.groundplane.managed")}},` +
		`"ProjectID":{{json (index .Config.Labels "com.groundplane.project-id")}},"EnvironmentID":{{json (index .Config.Labels "com.groundplane.environment-id")}},` +
		`"ServiceID":{{json (index .Config.Labels "com.groundplane.service-id")}},"Networks":{{json .NetworkSettings.Networks}},"Mounts":{{json .Mounts}}}`
	result, err := runEntryCommand(ctx, commands, runner.RunCmdOpts{Name: DockerExecutable,
		Args: append([]string{"container", "inspect", "--format", format}, ids...), CaptureLimitBytes: 1024 * 1024})
	if err != nil {
		return err
	}
	defer clear(result.Stdout)
	lines := bytes.Split(bytes.TrimSpace(result.Stdout), []byte{'\n'})
	if len(lines) != len(ids) {
		return invalidPostgresConsumedEnableOriginal()
	}
	members := make([]postgresRollbackTopologyMember, len(ids))
	for index, line := range lines {
		if json.Unmarshal(line, &members[index]) != nil {
			return invalidPostgresConsumedEnableOriginal()
		}
	}
	return matchPostgresConsumedEnableOriginalTopology(
		ids,
		members,
		target,
		observer,
		volume,
		network,
		networkID,
		socket,
		active,
	)
}

func matchPostgresConsumedEnableOriginalTopology(ids []string, members []postgresRollbackTopologyMember,
	target backingchange.FenceTarget, observer postgresRollbackObserver, volume postgresRollbackVolume,
	network, networkID, socket string, active *backingfence.PostgresRollbackStartedOriginal,
) error {
	if len(members) != len(ids) {
		return invalidPostgresConsumedEnableOriginal()
	}
	seen := make(map[string]bool, len(ids))
	alias := backingendpoint.New(target.ServiceID)
	agentFound := false
	for index, member := range members {
		if member.ID != ids[index] || seen[member.ID] {
			return invalidPostgresConsumedEnableOriginal()
		}
		seen[member.ID] = true
		if member.ID == target.ContainerID {
			if !matchPostgresConsumedEnableOriginalNetwork(member, network, networkID, alias, active) {
				return invalidPostgresConsumedEnableOriginal()
			}
			continue
		}
		if member.ProjectID == target.ProjectID || member.EnvironmentID == target.EnvironmentID ||
			member.ServiceID == target.ServiceID {
			return invalidPostgresConsumedEnableOriginal()
		}
		for name, endpoint := range member.Networks {
			if name != network && endpoint.NetworkID != networkID {
				continue
			}
			if matchesPostgresRollbackAlias(member.Name, alias) ||
				slices.ContainsFunc(
					endpoint.Aliases,
					func(value string) bool { return matchesPostgresRollbackAlias(value, alias) },
				) ||
				slices.ContainsFunc(
					endpoint.DNSNames,
					func(value string) bool { return matchesPostgresRollbackAlias(value, alias) },
				) {
				return invalidPostgresConsumedEnableOriginal()
			}
		}
		exactAgent := exactDormantRetirementObserver(member, observer)
		for _, mount := range member.Mounts {
			if exactAgent && mount.Type == "bind" && mount.RW && mount.Source == observer.VolumeRoot &&
				mount.Destination == observer.VolumeRoot {
				agentFound = true
				continue
			}
			if mount.Name == socket || mount.Name == volume.Name ||
				postgresRollbackOverlapsPath(
					mount.Source,
					volume.Device,
				) || postgresRollbackOverlapsPath(mount.Source, volume.Mountpoint) {
				return invalidPostgresConsumedEnableOriginal()
			}
		}
	}
	if !agentFound || !seen[target.ContainerID] {
		return invalidPostgresConsumedEnableOriginal()
	}
	return nil
}

func matchPostgresConsumedEnableOriginalNetwork(member postgresRollbackTopologyMember, network, networkID, alias string,
	active *backingfence.PostgresRollbackStartedOriginal,
) bool {
	if active == nil {
		if member.Running || len(member.Networks) > 1 {
			return false
		}
		for name, endpoint := range member.Networks {
			if name != network || endpoint.NetworkID != "" && endpoint.NetworkID != networkID ||
				endpoint.EndpointID != "" || endpoint.IPAddress != "" || endpoint.GlobalIPv6Address != "" {
				return false
			}
		}
		return true
	}
	endpoint, present := member.Networks[network]
	return active.ContainerID == member.ID && active.Address.Is4() && member.Running && len(member.Networks) == 1 &&
		present &&
		endpoint.NetworkID == networkID &&
		active.NetworkID == networkID &&
		endpoint.EndpointID == active.EndpointID &&
		endpoint.IPAddress == active.Address.String() &&
		endpoint.GlobalIPv6Address == "" &&
		slices.Contains(endpoint.Aliases, alias)
}
