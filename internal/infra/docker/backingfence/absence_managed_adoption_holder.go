package backingfence

import (
	"context"
	"strings"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/postgres16protocol"
	"github.com/AlanD20/groundplane/internal/infra/docker/environmentdirectoryhelper"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/containerd/errdefs"
	"github.com/moby/moby/api/types/container"
	"github.com/moby/moby/api/types/mount"
	"github.com/moby/moby/api/types/network"
	"github.com/moby/moby/client"
)

func (executor *Executor) attestManagedAdoptionHolder(
	ctx context.Context,
	holder backingchange.ManagedPostgresAdoptionHolder,
	volumeDir string,
	volumes map[string]AbsenceVolume,
	consumer, private network.Inspect,
) error {
	target := holder.Target
	if _, attached := consumer.Containers[target.ContainerID]; attached {
		return invalidManagedAdoptionHolder()
	}
	if _, attached := private.Containers[target.ContainerID]; attached {
		return invalidManagedAdoptionHolder()
	}
	result, err := executor.docker.ContainerInspect(ctx, target.ContainerID, client.ContainerInspectOptions{})
	if errdefs.IsNotFound(err) {
		return ctx.Err()
	}
	if err != nil {
		return censusConflict("retired PostgreSQL adoption holder could not be inspected", err)
	}
	entry := result.Container
	if entry.ID != target.ContainerID || entry.Image != target.ImageID || entry.Config == nil ||
		entry.State == nil || entry.HostConfig == nil || entry.State.OOMKilled || entry.HostConfig.Privileged ||
		!sameRuntimeLabels(entry.Config.Labels, target) || !inactiveDormantCandidateNetwork(entry, consumer) {
		return invalidManagedAdoptionHolder()
	}
	if endpoint, configured := entry.NetworkSettings.Networks[consumer.Name]; configured &&
		endpoint.NetworkID != consumer.ID {
		return invalidManagedAdoptionHolder()
	}
	actual, err := inspectState(target, entry.State, entry.HostConfig.RestartPolicy)
	if err != nil || actual.Status != Exited || !actual.RestartDisabled || actual.ExitCode != 0 ||
		!actual.FinishedAt.Equal(holder.FinishedAt) {
		return invalidManagedAdoptionHolder()
	}
	if err := executor.inspectVolume(ctx, target, volumeDir, entry.Mounts); err != nil {
		return err
	}
	if err := verifyManagedAdoptionHolderMounts(target, volumeDir, volumes, entry.Mounts); err != nil {
		return err
	}
	device, inode, err := environmentdirectoryhelper.InspectRetainedPostgresData(ctx, volumeDir, target.DataVolumeKey)
	if err != nil {
		return err
	}
	if (backingchange.PostgresStorageIdentity{Device: device, Inode: inode}) != holder.Storage {
		return invalidManagedAdoptionHolder()
	}
	return ctx.Err()
}

func verifyManagedAdoptionHolderMounts(target Target, volumeDir string, volumes map[string]AbsenceVolume,
	mounts []container.MountPoint,
) error {
	data := "gp_vol_" + strings.ToLower(target.DataVolumeID)
	socketSeen := false
	for _, current := range mounts {
		if current.Name == data {
			continue // inspectVolume already checked its sole exact mount.
		}
		owned, related := volumes[current.Name]
		if current.Destination == postgres16protocol.SocketDirectory {
			_, err := postgres16protocol.OpenSocketVolumeName(
				target.EnvironmentID,
				target.ServiceID,
				target.DataVolumeID,
				current.Name,
			)
			if socketSeen || err != nil || current.Type != mount.TypeVolume || current.Driver != "local" ||
				!current.RW || !related || owned != (AbsenceVolume{}) {
				return invalidManagedAdoptionHolder()
			}
			socketSeen = true
			continue
		}
		if related || insideBackingDirectory(current.Source, volumeDir) {
			return invalidManagedAdoptionHolder()
		}
	}
	return nil
}

func invalidManagedAdoptionHolder() error {
	return errs.New(
		errs.KindStateConflict,
		"retired PostgreSQL adoption holder differs from its clean shutdown and owned storage",
	)
}
