package composehelper

import (
	"bytes"
	"context"
	"encoding/json"
	"maps"
	"path/filepath"
	"slices"
	"strings"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/runner"
)

func inspectPostgresStandbyAccessRetirementDocker(
	ctx context.Context,
	commands runner.Runner,
	input PostgresReplicationStandbyInterruptionInput,
	removal backingchange.PostgresReplicationStandbyRemovalGrant,
	observer postgresRollbackObserver,
) (bool, error) {
	standby, placement := input.Bridge.Standby, input.Create.Preflight.Placement
	name := privatePostgresStandbyName(standby)
	knownIDs := []string{input.Created.ContainerID, removal.Observation.ContainerID}
	filters := []string{"name=^/" + name + "$"}
	for _, id := range knownIDs {
		if id != "" && !slices.Contains(filters, "id="+id) {
			if !validReplicationDockerID(id) {
				return false, invalidReplicationProbe()
			}
			filters = append(filters, "id="+id)
		}
	}
	for _, filter := range filters {
		present, err := listExactInterruptedPostgresStandby(ctx, commands, filter)
		if err != nil || present != "" {
			return false, invalidReplicationProbe()
		}
	}
	readRoot, err := runEntryCommand(ctx, commands, runner.RunCmdOpts{Name: DockerExecutable,
		Args: []string{"info", "--format", "{{.DockerRootDir}}"}, CaptureLimitBytes: 4096})
	defer clear(readRoot.Stdout)
	root, ok := strings.CutSuffix(string(readRoot.Stdout), "\n")
	if err != nil || !ok || !filepath.IsAbs(root) || filepath.Clean(root) != root || root == "/" ||
		strings.ContainsAny(root, "\r\n") {
		return false, invalidReplicationProbe()
	}
	active := input.Storage.AccessStage.Directory
	mountpoint := filepath.Join(root, "volumes", placement.AccessVolume, "_data")
	paths := []string{active, active + "-retired", mountpoint}
	present, err := inspectPostgresStandbyAccessRetirementVolumes(ctx, commands, input, mountpoint, paths)
	if err != nil {
		return false, err
	}
	if err := inspectPostgresStandbyAccessRetirementContainers(ctx, commands, observer, placement.AccessVolume, paths, name, knownIDs); err != nil {
		return false, err
	}
	return present, ctx.Err()
}

func inspectPostgresStandbyAccessRetirementVolumes(ctx context.Context, commands runner.Runner,
	input PostgresReplicationStandbyInterruptionInput, mountpoint string, paths []string,
) (bool, error) {
	placement := input.Create.Preflight.Placement
	list, err := runEntryCommand(ctx, commands, runner.RunCmdOpts{Name: DockerExecutable,
		Args: []string{"volume", "ls", "--quiet"}, CaptureLimitBytes: 256 * 1024})
	defer clear(list.Stdout)
	if err != nil {
		return false, err
	}
	names := strings.Fields(string(list.Stdout))
	if len(names) > 1024 {
		return false, invalidReplicationProbe()
	}
	slices.Sort(names)
	for index, name := range names {
		if strings.HasPrefix(name, "-") || index > 0 && name == names[index-1] {
			return false, invalidReplicationProbe()
		}
	}
	var present bool
	const format = `{"Name":{{json .Name}},"Driver":{{json .Driver}},"Scope":{{json .Scope}},` +
		`"Mountpoint":{{json .Mountpoint}},"Options":{{json .Options}},"Labels":{{json .Labels}}}`
	for batch := range slices.Chunk(names, postgresPrivateBridgeCensusBatch) {
		result, err := runEntryCommand(ctx, commands, runner.RunCmdOpts{Name: DockerExecutable,
			Args: append(
				[]string{"volume", "inspect", "--format", format, "--"},
				batch...), CaptureLimitBytes: 512 * 1024})
		if err != nil {
			return false, err
		}
		records := bytes.Split(bytes.TrimSpace(result.Stdout), []byte{'\n'})
		if len(records) != len(batch) {
			clear(result.Stdout)
			return false, invalidReplicationProbe()
		}
		for index, raw := range records {
			var volume dormantRetirementVolume
			if json.Unmarshal(raw, &volume) != nil || volume.Name != batch[index] {
				clear(result.Stdout)
				return false, invalidReplicationProbe()
			}
			if volume.Name == placement.AccessVolume {
				if volume.Mountpoint != mountpoint || !matchesPostgresStandbyAccessRetirementVolume(input, volume) {
					clear(result.Stdout)
					return false, invalidReplicationProbe()
				}
				present = true
			} else if overlapsPostgresStandbyAccessRetirementPaths(volume.Options["device"], paths) ||
				overlapsPostgresStandbyAccessRetirementPaths(volume.Mountpoint, paths) {
				clear(result.Stdout)
				return false, invalidReplicationProbe()
			}
		}
		clear(result.Stdout)
	}
	return present, ctx.Err()
}

func matchesPostgresStandbyAccessRetirementVolume(input PostgresReplicationStandbyInterruptionInput,
	volume dormantRetirementVolume,
) bool {
	create := input.Create
	return volume.Driver == "local" && volume.Scope == "local" && len(volume.Options) == 3 &&
		volume.Options["type"] == "none" && volume.Options["o"] == "bind" && volume.Options["device"] == input.Storage.AccessStage.Directory &&
		maps.Equal(
			volume.Labels,
			postgresReplicationAccessVolumeLabels(input.Bridge.Standby.Scope.Attempt.ID, create),
		)
}

func inspectPostgresStandbyAccessRetirementContainers(ctx context.Context, commands runner.Runner,
	observer postgresRollbackObserver, volume string, paths []string, standbyName string, knownIDs []string,
) error {
	list, err := runEntryCommand(ctx, commands, runner.RunCmdOpts{Name: DockerExecutable,
		Args: []string{"container", "ls", "--all", "--quiet", "--no-trunc"}, CaptureLimitBytes: 128 * 1024})
	defer clear(list.Stdout)
	ids := strings.Fields(string(list.Stdout))
	if err != nil || len(ids) == 0 || len(ids) > maximumPostgresPrivateBridgeContainers {
		return invalidReplicationProbe()
	}
	slices.Sort(ids)
	for index, id := range ids {
		if !validReplicationDockerID(id) || index > 0 && id == ids[index-1] {
			return invalidReplicationProbe()
		}
	}
	const format = `{"ID":{{json .Id}},"Name":{{json .Name}},"AgentID":{{json (index .Config.Labels "com.groundplane.agent-id")}},` +
		`"Hostname":{{json .Config.Hostname}},"Image":{{json .Config.Image}},"Mode":{{json .HostConfig.NetworkMode}},` +
		`"Running":{{json .State.Running}},"Kind":{{json (index .Config.Labels "com.groundplane.kind")}},` +
		`"Managed":{{json (index .Config.Labels "com.groundplane.managed")}},"Mounts":{{json .Mounts}}}`
	var observerFound bool
	for batch := range slices.Chunk(ids, postgresPrivateBridgeCensusBatch) {
		result, err := runEntryCommand(ctx, commands, runner.RunCmdOpts{Name: DockerExecutable,
			Args: append(
				[]string{"container", "inspect", "--format", format},
				batch...), CaptureLimitBytes: 512 * 1024})
		if err != nil {
			return err
		}
		records := bytes.Split(bytes.TrimSpace(result.Stdout), []byte{'\n'})
		if len(records) != len(batch) {
			clear(result.Stdout)
			return invalidReplicationProbe()
		}
		for index, raw := range records {
			var member postgresRollbackTopologyMember
			if json.Unmarshal(raw, &member) != nil || member.ID != batch[index] ||
				member.Name == "/"+standbyName || slices.Contains(knownIDs, member.ID) {
				clear(result.Stdout)
				return invalidReplicationProbe()
			}
			self := exactDormantRetirementObserver(member, observer)
			for _, mount := range member.Mounts {
				if self && mount.Type == "bind" && mount.RW && mount.Source == observer.VolumeRoot &&
					mount.Destination == observer.VolumeRoot {
					observerFound = true
					continue
				}
				if mount.Name == volume || overlapsPostgresStandbyAccessRetirementPaths(mount.Source, paths) {
					clear(result.Stdout)
					return invalidReplicationProbe()
				}
			}
		}
		clear(result.Stdout)
	}
	if !observerFound {
		return invalidReplicationProbe()
	}
	return ctx.Err()
}

func overlapsPostgresStandbyAccessRetirementPaths(source string, paths []string) bool {
	return slices.ContainsFunc(paths, func(path string) bool { return postgresRollbackOverlapsPath(source, path) })
}
