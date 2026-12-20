package composehelper

import (
	"bytes"
	"context"
	"encoding/json"
	"net/netip"
	"slices"
	"strings"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/networkname"
	"github.com/AlanD20/groundplane/internal/common/runner"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

func (bound managedAdoptionIncumbent) inspectDockerCustody(
	ctx context.Context,
	commands runner.Runner,
	stopped bool,
) error {
	selected, prior := bound.plan.Preflight, bound.prior
	consumer, err := networkname.New(prior.ConsumerNetworkID)
	if err != nil {
		return err
	}
	if stopped {
		dockerID, err := inspectDirectRestoreNetwork(
			ctx,
			commands,
			consumer,
			prior.Target.ProjectID,
			prior.Target.EnvironmentID,
		)
		if err != nil {
			return err
		}
		if dockerID != selected.ConsumerDockerID {
			return invalidManagedPostgresAdoptionCustody()
		}
		if err := inspectManagedPostgresAdoptionVacantBridge(ctx, commands, selected); err != nil {
			return err
		}
	} else {
		endpoint, err := inspectManagedPostgresAdoptionEndpoint(ctx, commands, prior, selected.ConsumerSubnet)
		if err != nil {
			return err
		}
		if endpoint.DockerID != selected.ConsumerDockerID || endpoint.EndpointID != selected.ConsumerEndpointID ||
			endpoint.IP != selected.ConsumerIP {
			return invalidManagedPostgresAdoptionCustody()
		}
	}
	index := slices.IndexFunc(bound.artifact.Volumes, func(volume *agentpb.ComposeVolume) bool {
		return volume.GetVolumeId() == selected.VolumeID && volume.GetComposeName() == selected.VolumeKey
	})
	if index < 0 {
		return invalidManagedPostgresAdoptionCustody()
	}
	data := bound.artifact.Volumes[index]
	volume, err := readPostgresRollbackVolume(
		ctx,
		commands,
		prior.AuthorizedVolumeDirectory,
		selected.VolumeKey,
		data.GetDockerName(),
	)
	if err != nil {
		return err
	}
	if err := inspectManagedPostgresAdoptionVolumeAliases(ctx, commands, volume, data, bound.artifact.ProjectName); err != nil {
		return err
	}
	return inspectManagedPostgresAdoptionContainers(
		ctx,
		commands,
		prior.Target,
		selected,
		bound.observer,
		volume,
		consumer,
		stopped,
	)
}

func inspectManagedPostgresAdoptionVacantBridge(ctx context.Context, commands runner.Runner,
	selected executionplan.ManagedPostgresAdoptionPreflight,
) error {
	const capture = 1024 * 1024
	read, err := runEntryCommand(ctx, commands, runner.RunCmdOpts{Name: DockerExecutable, CaptureLimitBytes: capture,
		Args: []string{"network", "inspect", "--format", "{{json .}}", selected.ConsumerDockerID}})
	defer clear(read.Stdout)
	if err != nil {
		return err
	}
	var network postgresAdoptionBridge
	if len(read.Stdout) >= capture || json.Unmarshal(read.Stdout, &network) != nil ||
		network.ID != selected.ConsumerDockerID ||
		network.Scope != "local" ||
		network.Driver != "bridge" ||
		len(network.Containers) > 384 {
		return invalidManagedPostgresAdoptionCustody()
	}
	return verifyManagedPostgresAdoptionVacantBridge(network.Containers, selected)
}

func verifyManagedPostgresAdoptionVacantBridge(members map[string]postgresAdoptionBridgeEndpoint,
	selected executionplan.ManagedPostgresAdoptionPreflight,
) error {
	for id, endpoint := range members {
		address, err := netip.ParsePrefix(endpoint.IPv4Address)
		if !validOwnedNetworkID(id) || id == selected.ContainerID || !validOwnedNetworkID(endpoint.EndpointID) ||
			endpoint.EndpointID == selected.ConsumerEndpointID || err != nil || address.Addr() == selected.ConsumerIP ||
			matchesPostgresRollbackAlias(endpoint.Name, selected.StableAlias) {
			return invalidManagedPostgresAdoptionCustody()
		}
	}
	return nil
}

func inspectManagedPostgresAdoptionVolumeAliases(
	ctx context.Context,
	commands runner.Runner,
	selected postgresRollbackVolume,
	data *agentpb.ComposeVolume,
	projectName string,
) error {
	result, err := runEntryCommand(
		ctx,
		commands,
		runner.RunCmdOpts{Name: DockerExecutable, Args: []string{"volume", "ls", "--quiet"}},
	)
	defer clear(result.Stdout)
	if err != nil {
		return err
	}
	names := strings.Fields(string(result.Stdout))
	if len(names) == 0 || len(names) > 1024 ||
		slices.ContainsFunc(names, func(name string) bool { return strings.HasPrefix(name, "-") }) {
		return invalidManagedPostgresAdoptionCustody()
	}
	const capBytes = 2 * 1024 * 1024
	rows, err := runEntryCommand(ctx, commands, runner.RunCmdOpts{Name: DockerExecutable, CaptureLimitBytes: capBytes,
		Args: append([]string{"volume", "inspect", "--format", "{{json .}}", "--"}, names...)})
	defer clear(rows.Stdout)
	if err != nil {
		return err
	}
	lines := bytes.Split(bytes.TrimSpace(rows.Stdout), []byte{'\n'})
	if len(lines) != len(names) || len(rows.Stdout) >= capBytes {
		return invalidManagedPostgresAdoptionCustody()
	}
	found := false
	for index, raw := range lines {
		var volume dormantRetirementVolume
		if json.Unmarshal(raw, &volume) != nil || volume.Name != names[index] {
			return invalidManagedPostgresAdoptionCustody()
		}
		if volume.Name == selected.Name {
			if found || volume.Scope != "local" || volume.Mountpoint != selected.Mountpoint ||
				!managedVolumeMatches(volume.managedVolumeInspection, data, selected.Device, projectName) {
				return invalidManagedPostgresAdoptionCustody()
			}
			found = true
			continue
		}
		if postgresRollbackOverlapsPath(volume.Options["device"], selected.Device) ||
			postgresRollbackOverlapsPath(volume.Options["device"], selected.Mountpoint) ||
			postgresRollbackOverlapsPath(volume.Mountpoint, selected.Device) ||
			postgresRollbackOverlapsPath(volume.Mountpoint, selected.Mountpoint) {
			return invalidManagedPostgresAdoptionCustody()
		}
	}
	if !found {
		return invalidManagedPostgresAdoptionCustody()
	}
	return nil
}

type postgresAdoptionCustodyMember struct {
	postgresRollbackTopologyMember
	PID, IPC string
}

func inspectManagedPostgresAdoptionContainers(
	ctx context.Context,
	commands runner.Runner,
	target backingchange.FenceTarget,
	selected executionplan.ManagedPostgresAdoptionPreflight,
	observer postgresRollbackObserver,
	volume postgresRollbackVolume,
	consumer string,
	stopped bool,
) error {
	result, err := runEntryCommand(ctx, commands, runner.RunCmdOpts{Name: DockerExecutable,
		Args: []string{"container", "ls", "--all", "--quiet", "--no-trunc"}})
	defer clear(result.Stdout)
	if err != nil {
		return err
	}
	ids := strings.Fields(string(result.Stdout))
	if len(ids) == 0 || len(ids) > 384 ||
		slices.ContainsFunc(ids, func(id string) bool { return !validComponentContainerID(id) }) {
		return invalidManagedPostgresAdoptionCustody()
	}
	const format = `{"ID":{{json .Id}},"Name":{{json .Name}},"AgentID":{{json (index .Config.Labels "com.groundplane.agent-id")}},` +
		`"Hostname":{{json .Config.Hostname}},"Image":{{json .Config.Image}},"Mode":{{json .HostConfig.NetworkMode}},` +
		`"PID":{{json .HostConfig.PidMode}},"IPC":{{json .HostConfig.IpcMode}},` +
		`"Running":{{json .State.Running}},"Kind":{{json (index .Config.Labels "com.groundplane.kind")}},` +
		`"Managed":{{json (index .Config.Labels "com.groundplane.managed")}},` +
		`"ProjectID":{{json (index .Config.Labels "com.groundplane.project-id")}},` +
		`"EnvironmentID":{{json (index .Config.Labels "com.groundplane.environment-id")}},` +
		`"ServiceID":{{json (index .Config.Labels "com.groundplane.service-id")}},` +
		`"Networks":{{json .NetworkSettings.Networks}},"Mounts":{{json .Mounts}}}`
	const capBytes = 1024 * 1024
	rows, err := runEntryCommand(ctx, commands, runner.RunCmdOpts{Name: DockerExecutable, CaptureLimitBytes: capBytes,
		Args: append([]string{"container", "inspect", "--format", format}, ids...)})
	defer clear(rows.Stdout)
	if err != nil {
		return err
	}
	lines := bytes.Split(bytes.TrimSpace(rows.Stdout), []byte{'\n'})
	if len(lines) != len(ids) || len(rows.Stdout) >= capBytes {
		return invalidManagedPostgresAdoptionCustody()
	}
	members := make([]postgresAdoptionCustodyMember, len(ids))
	for index, raw := range lines {
		if json.Unmarshal(raw, &members[index]) != nil || members[index].ID != ids[index] {
			return invalidManagedPostgresAdoptionCustody()
		}
	}
	return verifyManagedPostgresAdoptionContainers(members, target, selected, observer, volume, consumer, stopped)
}

func verifyManagedPostgresAdoptionContainers(
	members []postgresAdoptionCustodyMember,
	target backingchange.FenceTarget,
	selected executionplan.ManagedPostgresAdoptionPreflight,
	observer postgresRollbackObserver,
	volume postgresRollbackVolume,
	consumer string,
	stopped bool,
) error {
	seen := make(map[string]bool, len(members))
	original, observerMount := false, false
	for _, row := range members {
		member := row.postgresRollbackTopologyMember
		if seen[member.ID] {
			return invalidManagedPostgresAdoptionCustody()
		}
		seen[member.ID] = true
		if member.ID == selected.ContainerID {
			endpoint, attached := member.Networks[consumer]
			if member.Running == stopped || member.Mode != consumer || len(member.Networks) > 1 ||
				(!stopped || len(member.Networks) == 1) && !attached ||
				attached && endpoint.NetworkID != selected.ConsumerDockerID ||
				stopped &&
					(endpoint.EndpointID != "" || endpoint.IPAddress != "" || endpoint.GlobalIPv6Address != "") ||
				!stopped &&
					(endpoint.EndpointID != selected.ConsumerEndpointID || endpoint.IPAddress != selected.ConsumerIP.String()) {
				return invalidManagedPostgresAdoptionCustody()
			}
			original = true
			continue
		}
		if member.ProjectID == target.ProjectID || member.EnvironmentID == target.EnvironmentID ||
			member.ServiceID == target.ServiceID ||
			strings.HasPrefix(member.Mode, "container:") ||
			strings.HasPrefix(row.PID, "container:") ||
			strings.HasPrefix(row.IPC, "container:") ||
			matchesPostgresRollbackAlias(member.Name, selected.StableAlias) {
			return invalidManagedPostgresAdoptionCustody()
		}
		for name, endpoint := range member.Networks {
			if name != consumer && endpoint.NetworkID != selected.ConsumerDockerID {
				continue
			}
			if endpoint.IPAddress == selected.ConsumerIP.String() ||
				endpoint.EndpointID == selected.ConsumerEndpointID ||
				slices.ContainsFunc(
					endpoint.Aliases,
					func(alias string) bool { return matchesPostgresRollbackAlias(alias, selected.StableAlias) },
				) ||
				slices.ContainsFunc(
					endpoint.DNSNames,
					func(alias string) bool { return matchesPostgresRollbackAlias(alias, selected.StableAlias) },
				) {
				return invalidManagedPostgresAdoptionCustody()
			}
		}
		exactObserver := exactDormantRetirementObserver(member, observer)
		for _, mount := range member.Mounts {
			if exactObserver && mount.Type == "bind" && mount.RW && mount.Source == observer.VolumeRoot &&
				mount.Destination == observer.VolumeRoot {
				observerMount = true
				continue
			}
			if mount.Name == volume.Name || postgresRollbackOverlapsPath(mount.Source, volume.Device) ||
				postgresRollbackOverlapsPath(mount.Source, volume.Mountpoint) {
				return invalidManagedPostgresAdoptionCustody()
			}
		}
	}
	if !original || !observerMount {
		return invalidManagedPostgresAdoptionCustody()
	}
	return nil
}
