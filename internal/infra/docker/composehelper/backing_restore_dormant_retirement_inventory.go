package composehelper

import (
	"bytes"
	"context"
	"encoding/json"
	"path/filepath"
	"slices"
	"strings"

	"github.com/AlanD20/groundplane/internal/common/runner"
	"github.com/AlanD20/groundplane/internal/common/workloadimage"
)

type dormantPostgresRetirementState struct{ Container, Volume, Directory bool }

type dormantRetirementVolume struct {
	managedVolumeInspection
	Mountpoint string
	Scope      string
}

func postgresDormantRetirementDockerState(ctx context.Context, taskRunner runner.Runner, spec dormantPostgresSpec,
	containerID string, observer postgresRollbackObserver,
) (dormantPostgresRetirementState, error) {
	return postgresDormantRetirementDockerStateWithSocket(ctx, taskRunner, spec, containerID, "", observer)
}

func postgresDormantRetirementDockerStateWithSocket(
	ctx context.Context,
	taskRunner runner.Runner,
	spec dormantPostgresSpec,
	containerID, socketMountpoint string,
	observer postgresRollbackObserver,
) (dormantPostgresRetirementState, error) {
	var zero dormantPostgresRetirementState
	selected := filepath.Join(spec.artifact.AuthorizedVolumeDir, spec.data.GetComposeName())
	mountpoint, err := readDormantRetirementVolumesWithSocket(ctx, taskRunner, spec, selected, socketMountpoint)
	if err != nil {
		return zero, err
	}
	volume := mountpoint != ""
	containerPresent, err := readDormantRetirementContainersWithSocket(
		ctx,
		taskRunner,
		spec,
		selected,
		mountpoint,
		containerID,
		socketMountpoint,
		observer,
	)
	if err != nil {
		return zero, err
	}
	composeMembers, err := listDormantPostgresContainers(ctx, taskRunner, spec)
	if err != nil {
		return zero, err
	}
	if containerPresent && (!volume || len(composeMembers) != 1 || composeMembers[0] != containerID) ||
		!containerPresent && len(composeMembers) != 0 {
		return zero, invalidDormantPostgresRetirement()
	}
	return dormantPostgresRetirementState{Container: containerPresent, Volume: volume}, nil
}

func readDormantRetirementVolumes(
	ctx context.Context,
	taskRunner runner.Runner,
	spec dormantPostgresSpec,
	selected string,
) (string, error) {
	return readDormantRetirementVolumesWithSocket(ctx, taskRunner, spec, selected, "")
}

func readDormantRetirementVolumesWithSocket(
	ctx context.Context,
	taskRunner runner.Runner,
	spec dormantPostgresSpec,
	selected, socketMountpoint string,
) (string, error) {
	result, err := runEntryCommand(
		ctx,
		taskRunner,
		runner.RunCmdOpts{Name: DockerExecutable, Args: []string{"volume", "ls", "--quiet"}},
	)
	if err != nil {
		return "", err
	}
	defer clear(result.Stdout)
	names := strings.Fields(string(result.Stdout))
	if len(names) == 0 {
		if socketMountpoint != "" {
			return "", invalidDormantPostgresRetirement()
		}
		return "", nil
	}
	if len(names) > 1024 || slices.ContainsFunc(names, func(name string) bool { return strings.HasPrefix(name, "-") }) {
		return "", invalidDormantPostgresRetirement()
	}
	observed, err := runEntryCommand(ctx, taskRunner, runner.RunCmdOpts{Name: DockerExecutable,
		Args: append(
			[]string{"volume", "inspect", "--format", "{{json .}}", "--"},
			names...), CaptureLimitBytes: 2 * 1024 * 1024})
	if err != nil {
		return "", err
	}
	defer clear(observed.Stdout)
	records := bytes.Split(bytes.TrimSpace(observed.Stdout), []byte{'\n'})
	if len(records) != len(names) {
		return "", invalidDormantPostgresRetirement()
	}
	var mountpoint string
	var socketFound bool
	for index, raw := range records {
		var volume dormantRetirementVolume
		if json.Unmarshal(raw, &volume) != nil || volume.Name != names[index] {
			return "", invalidDormantPostgresRetirement()
		}
		if socketMountpoint != "" {
			ownedSocket := volume.Name == spec.socket.DockerName()
			if ownedSocket {
				if socketFound || volume.Mountpoint != socketMountpoint || volume.Scope != "local" ||
					volume.Driver != "local" || len(volume.Options) != 0 || !spec.socket.MatchesDockerLabels(volume.Labels) {
					return "", invalidDormantPostgresRetirement()
				}
				socketFound = true
			} else if postgresRollbackOverlapsPath(volume.Options["device"], socketMountpoint) ||
				postgresRollbackOverlapsPath(volume.Mountpoint, socketMountpoint) {
				return "", invalidDormantPostgresRetirement()
			}
		}
		if volume.Name == spec.data.GetDockerName() {
			if mountpoint != "" || volume.Scope != "local" || !filepath.IsAbs(volume.Mountpoint) ||
				filepath.Clean(volume.Mountpoint) != volume.Mountpoint ||
				!managedVolumeMatches(volume.managedVolumeInspection, spec.data, selected, spec.artifact.ProjectName) {
				return "", invalidDormantPostgresRetirement()
			}
			mountpoint = volume.Mountpoint
		} else if postgresRollbackOverlapsPath(volume.Options["device"], selected) ||
			postgresRollbackOverlapsPath(volume.Mountpoint, selected) {
			return "", invalidDormantPostgresRetirement()
		}
	}
	if socketMountpoint != "" && !socketFound {
		return "", invalidDormantPostgresRetirement()
	}
	return mountpoint, nil
}

func readDormantRetirementContainers(ctx context.Context, taskRunner runner.Runner, spec dormantPostgresSpec,
	selected, mountpoint, containerID string, observer postgresRollbackObserver,
) (bool, error) {
	return readDormantRetirementContainersWithSocket(
		ctx,
		taskRunner,
		spec,
		selected,
		mountpoint,
		containerID,
		"",
		observer,
	)
}

func readDormantRetirementContainersWithSocket(ctx context.Context, taskRunner runner.Runner, spec dormantPostgresSpec,
	selected, mountpoint, containerID, socketMountpoint string, observer postgresRollbackObserver,
) (bool, error) {
	result, err := runEntryCommand(ctx, taskRunner, runner.RunCmdOpts{Name: DockerExecutable,
		Args: []string{"container", "ls", "--all", "--quiet", "--no-trunc"}})
	if err != nil {
		return false, err
	}
	defer clear(result.Stdout)
	ids := strings.Fields(string(result.Stdout))
	if len(ids) == 0 || len(ids) > 384 || slices.ContainsFunc(ids, func(id string) bool {
		return !workloadimage.LocalIDValid("sha256:" + id)
	}) {
		return false, invalidDormantPostgresRetirement()
	}
	const format = `{"ID":{{json .Id}},"Name":{{json .Name}},"AgentID":{{json (index .Config.Labels "com.groundplane.agent-id")}},` +
		`"Hostname":{{json .Config.Hostname}},"Image":{{json .Config.Image}},"Mode":{{json .HostConfig.NetworkMode}},` +
		`"Running":{{json .State.Running}},"Kind":{{json (index .Config.Labels "com.groundplane.kind")}},` +
		`"Managed":{{json (index .Config.Labels "com.groundplane.managed")}},"Mounts":{{json .Mounts}}}`
	observed, err := runEntryCommand(ctx, taskRunner, runner.RunCmdOpts{Name: DockerExecutable,
		Args: append([]string{"container", "inspect", "--format", format}, ids...), CaptureLimitBytes: 1024 * 1024})
	if err != nil {
		return false, err
	}
	defer clear(observed.Stdout)
	records := bytes.Split(bytes.TrimSpace(observed.Stdout), []byte{'\n'})
	if len(records) != len(ids) {
		return false, invalidDormantPostgresRetirement()
	}
	containerFound, observerFound := false, false
	seen := make(map[string]bool, len(records))
	for index, raw := range records {
		var member postgresRollbackTopologyMember
		if json.Unmarshal(raw, &member) != nil || member.ID != ids[index] || seen[member.ID] {
			return false, invalidDormantPostgresRetirement()
		}
		seen[member.ID] = true
		if member.ID == containerID {
			if member.Running || mountpoint == "" {
				return false, invalidDormantPostgresRetirement()
			}
			containerFound = true
			continue
		}
		isObserver := exactDormantRetirementObserver(member, observer)
		for _, mount := range member.Mounts {
			if isObserver && mount.Type == "bind" && mount.RW && mount.Source == observer.VolumeRoot &&
				mount.Destination == observer.VolumeRoot {
				observerFound = true
				continue
			}
			if mount.Name == spec.data.GetDockerName() || postgresRollbackOverlapsPath(mount.Source, selected) ||
				mountpoint != "" && postgresRollbackOverlapsPath(mount.Source, mountpoint) ||
				socketMountpoint != "" && postgresRollbackOverlapsPath(mount.Source, socketMountpoint) {
				return false, invalidDormantPostgresRetirement()
			}
		}
	}
	if !observerFound {
		return false, invalidDormantPostgresRetirement()
	}
	return containerFound, nil
}

func exactDormantRetirementObserver(member postgresRollbackTopologyMember, observer postgresRollbackObserver) bool {
	return validComponentContainerID(observer.ContainerID) && member.ID == observer.ContainerID &&
		observer.Hostname != "" && member.Hostname == observer.Hostname &&
		member.AgentID == observer.AgentID && member.Image == observer.Image && member.Mode == "host" && member.Running &&
		member.Managed == "true" &&
		member.Kind == "agent" &&
		member.Name == "/groundplane-agent"
}
