package composehelper

import (
	"context"
	"encoding/json"
	"path/filepath"
	"strings"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/runner"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
)

// Verify that neither a raw bind nor an alias of the local bind-backed volume
// can still use the captured data path before moving its directory.
func verifyManagedProvisionDataDetached(
	ctx context.Context,
	commands runner.Runner,
	volumeRoot, directory string,
	attempt workexecution.Attempt,
) error {
	observer, err := localPostgresRollbackObserver(attempt.Executor.AgentID, volumeRoot)
	if err != nil {
		return err
	}
	return verifyPostgresDataMountCustody(ctx, commands, postgresDataMountCustody{
		observer: observer, paths: []string{directory}, actor: attempt.Executor, workID: attempt.WorkItemID,
	})
}

type postgresDataMountCustody struct {
	workID                         string
	paths                          []string
	actor                          workexecution.Identity
	observer                       postgresRollbackObserver
	stageVolume                    string
	stageUsers                     [2]string
	candidateVolume, candidateUser string
}

func verifyPostgresDataMountCustody(
	ctx context.Context,
	commands runner.Runner,
	custody postgresDataMountCustody,
) error {
	const capture = 1024 * 1024
	list, err := runEntryCommand(ctx, commands, runner.RunCmdOpts{Name: DockerExecutable,
		Args: []string{"container", "ls", "--all", "--quiet", "--no-trunc"}, CaptureLimitBytes: capture})
	if err != nil {
		return err
	}
	defer clear(list.Stdout)
	if len(list.Stdout) >= capture {
		return invalidManagedPostgresProvisionCleanup()
	}
	volumes := make(map[string]bool)
	for _, id := range strings.Fields(string(list.Stdout)) {
		if !validComponentContainerID(id) {
			return invalidManagedPostgresProvisionCleanup()
		}
		if err := verifyPostgresContainerMountCustody(ctx, commands, id, custody, volumes); err != nil {
			return err
		}
	}
	return ctx.Err()
}

func verifyPostgresContainerMountCustody(ctx context.Context, commands runner.Runner, id string,
	custody postgresDataMountCustody, volumes map[string]bool,
) error {
	const format = `{"ID":{{json .Id}},"Name":{{json .Name}},"AgentID":{{json (index .Config.Labels "com.groundplane.agent-id")}},` +
		`"Hostname":{{json .Config.Hostname}},"Image":{{json .Config.Image}},"Mode":{{json .HostConfig.NetworkMode}},` +
		`"Running":{{json .State.Running}},"Kind":{{json (index .Config.Labels "com.groundplane.kind")}},` +
		`"Managed":{{json (index .Config.Labels "com.groundplane.managed")}},"Mounts":{{json .Mounts}},"Labels":{{json .Config.Labels}}}`
	result, err := runEntryCommand(ctx, commands, runner.RunCmdOpts{Name: DockerExecutable,
		Args: []string{"container", "inspect", "--format", format, id}, CaptureLimitBytes: 1024 * 1024})
	if err != nil {
		return err
	}
	defer clear(result.Stdout)
	var container struct {
		postgresRollbackTopologyMember
		Labels map[string]string
	}
	if json.Unmarshal(result.Stdout, &container) != nil || container.ID != id {
		return invalidManagedPostgresProvisionCleanup()
	}
	member := container.postgresRollbackTopologyMember
	root := custody.observer.VolumeRoot
	exactAgent := exactDormantRetirementObserver(member, custody.observer)
	for _, mount := range member.Mounts {
		switch mount.Type {
		case "bind":
			if mount.Source == root && mount.Destination == root && mount.RW &&
				(exactAgent || managedProvisionSharedRoot(container.Labels, custody.actor, custody.workID)) {
				continue
			}
			if !filepath.IsAbs(mount.Source) || custody.overlaps(mount.Source) {
				return invalidManagedPostgresProvisionCleanup()
			}
		case "volume":
			if custody.candidateUser != "" && id == custody.candidateUser && mount.Name == custody.candidateVolume {
				continue
			}
			if custody.stageVolume != "" && mount.Name == custody.stageVolume &&
				(id == custody.stageUsers[0] || id == custody.stageUsers[1]) {
				continue
			}
			if volumes[mount.Name] {
				continue
			}
			if !validManagedProvisionVolumeName(mount.Name) {
				return invalidManagedPostgresProvisionCleanup()
			}
			volume, found, failure, err := inspectManagedComposeVolume(ctx, commands, mount.Name)
			if err != nil {
				return err
			}
			if !found || failure != nil || volume.Name != mount.Name {
				return invalidManagedPostgresProvisionCleanup()
			}
			device := volume.Options["device"]
			if filepath.IsAbs(device) && custody.overlaps(device) {
				return invalidManagedPostgresProvisionCleanup()
			}
			volumes[mount.Name] = true
		}
	}
	return nil
}

func (custody postgresDataMountCustody) overlaps(path string) bool {
	for _, protected := range custody.paths {
		if managedProvisionPathsOverlap(path, protected) {
			return true
		}
	}
	return false
}

func managedProvisionSharedRoot(labels map[string]string, actor workexecution.Identity, ownerWorkID string) bool {
	role := labels["io.groundplane.role"]
	workID := labels["io.groundplane.work-item"]
	return (role == "release-executor" || role == "recovery-executor") &&
		labels["io.groundplane.host"] == actor.HostID &&
		workID != ownerWorkID && ids.Validate(ids.KindWorkItem, workID) == nil
}

func validManagedProvisionVolumeName(name string) bool {
	if len(name) < 2 || len(name) > 255 {
		return false
	}
	for index, char := range name {
		if char >= 'a' && char <= 'z' || char >= 'A' && char <= 'Z' || char >= '0' && char <= '9' {
			continue
		}
		if index == 0 || char != '.' && char != '-' && char != '_' {
			return false
		}
	}
	return true
}

func managedProvisionPathsOverlap(left, right string) bool {
	left, right = filepath.Clean(left), filepath.Clean(right)
	separator := string(filepath.Separator)
	return left == right || left == separator || right == separator ||
		strings.HasPrefix(left, right+separator) || strings.HasPrefix(right, left+separator)
}
