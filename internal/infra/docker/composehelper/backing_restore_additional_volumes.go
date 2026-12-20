package composehelper

import (
	"context"
	"encoding/json"
	"path/filepath"
	"strings"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/runner"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

func verifyPostgresRestoreAttachments(ctx context.Context, commands runner.Runner, spec dormantPostgresSpec,
	candidate string,
) error {
	if candidate != "" && spec.service != nil {
		if err := verifyPostgresRuntimeSettings(ctx, spec.artifact, spec.service, candidate); err != nil {
			return err
		}
	}
	if len(spec.additionalVolumes) == 0 {
		return nil
	}
	directory := spec.artifact.GetAuthorizedVolumeDir()
	data, err := readPostgresDataIdentity(directory, spec.data.GetComposeName())
	if err != nil {
		return err
	}
	identities := map[PostgresDataIdentity]bool{data: true}
	for _, attachment := range spec.additionalVolumes {
		volume := attachment.Volume
		storage, err := readPostgresVolumeIdentity(directory, volume.GetComposeName())
		if err != nil {
			return err
		}
		if identities[storage] {
			return foreignDormantPostgresRestore()
		}
		identities[storage] = true
		name := volume.GetDockerName()
		inspection, exists, failure, err := inspectManagedComposeVolume(ctx, commands, name)
		if err != nil {
			return err
		}
		if !exists || failure != nil ||
			!managedVolumeMatches(
				inspection,
				volume,
				filepath.Join(directory, volume.GetComposeName()),
				spec.artifact.GetProjectName(),
			) {
			return foreignDormantPostgresRestore()
		}
		if err := verifyPostgresVolumeNoWritableOverlap(
			ctx,
			commands,
			name,
			candidate,
			attachment.ReadOnly,
		); err != nil {
			return err
		}
	}
	return nil
}

func verifyPostgresVolumeNoWritableOverlap(
	ctx context.Context,
	commands runner.Runner,
	volume, candidate string,
	readOnly bool,
) error {
	containers, err := runEntryCommand(ctx, commands, runner.RunCmdOpts{Name: DockerExecutable,
		Args: []string{"container", "ls", "--all", "--quiet", "--no-trunc", "--filter", "volume=" + volume}})
	if err != nil {
		return err
	}
	defer clear(containers.Stdout)
	for _, id := range strings.Fields(string(containers.Stdout)) {
		if id == candidate {
			continue
		}
		if !readOnly || !validComponentContainerID(id) {
			return foreignDormantPostgresRestore()
		}
		result, err := runEntryCommand(ctx, commands, runner.RunCmdOpts{Name: DockerExecutable,
			Args: []string{"container", "inspect", "--format", "{{json .Mounts}}", id}})
		if err != nil {
			return err
		}
		var mounts []dormantPostgresMount
		err = json.Unmarshal(result.Stdout, &mounts)
		clear(result.Stdout)
		if err != nil {
			return foreignDormantPostgresRestore()
		}
		for _, mount := range mounts {
			if mount.Type == "volume" && mount.Name == volume && mount.Writable {
				return foreignDormantPostgresRestore()
			}
		}
	}
	return nil
}

func verifyPostgresRetainedAdditionalVolumes(
	ctx context.Context,
	commands runner.Runner,
	artifact *agentpb.ComposeArtifact,
	target backingchange.FenceTarget,
) error {
	service := artifact.GetServices()[0]
	attachments, err := retainedPostgresAdditionalVolumes(artifact, service, target.DataVolumeID)
	if err != nil {
		return err
	}
	spec := dormantPostgresSpec{artifact: artifact, additionalVolumes: attachments,
		data: &agentpb.ComposeVolume{ComposeName: target.DataVolumeKey}}
	if err := verifyPostgresRestoreAttachments(ctx, commands, spec, target.ContainerID); err != nil {
		return err
	}
	result, err := runEntryCommand(ctx, commands, runner.RunCmdOpts{Name: DockerExecutable,
		Args: []string{"container", "inspect", "--format", "{{json .Mounts}}", target.ContainerID}})
	if err != nil {
		return err
	}
	defer clear(result.Stdout)
	var actual []dormantPostgresMount
	if json.Unmarshal(result.Stdout, &actual) != nil {
		return invalidPostgresRollbackOriginalReadback()
	}
	for _, attachment := range attachments {
		expected := 0
		for _, mount := range actual {
			if mount.Destination != attachment.Target {
				continue
			}
			if mount.Type != "volume" || mount.Name != attachment.Volume.GetDockerName() ||
				mount.Writable == attachment.ReadOnly {
				return invalidPostgresRollbackOriginalReadback()
			}
			expected++
		}
		if expected != 1 {
			return invalidPostgresRollbackOriginalReadback()
		}
	}
	return nil
}

// A retained artifact is reopened against the original's approved digest
// before this readback. Its declared Volumes include unattached storage.
func retainedPostgresAdditionalVolumes(artifact *agentpb.ComposeArtifact, service *agentpb.ComposeService,
	dataVolumeID string,
) ([]executionplan.BackingPostgresVolumeMount, error) {
	owned := make(map[string]string, len(artifact.GetVolumes()))
	for _, volume := range artifact.GetVolumes() {
		owned[volume.GetVolumeId()] = volume.GetComposeName()
	}
	return executionplan.BackingPostgresPriorAdditionalVolumes(artifact, service, dataVolumeID, owned)
}
