package postgres16execution

import (
	"context"
	"slices"
	"strings"
	"time"

	"github.com/AlanD20/groundplane/internal/common/postgres16protocol"
	"github.com/AlanD20/groundplane/internal/common/workloadimage"
	"github.com/moby/moby/api/types/container"
	"github.com/moby/moby/api/types/mount"
	"github.com/moby/moby/client"

	"github.com/AlanD20/groundplane/pkg/errs"
)

const postgresDataPath = "/var/lib/postgresql/data"

// Selection is derived by the Agent from its sealed Backup Service fact and
// Compose artifact. It is not a Docker name, a user-selected mount, or a
// snapshot of whatever the daemon currently reports.
type Selection struct {
	ImageReference string
	ImageID        string
	Labels         map[string]string
	VolumeName     string
	VolumeLabels   map[string]string
	Socket         *postgres16protocol.SocketVolume
}

// ResolveContainer requires one running container with all sealed labels and
// the selected native image, and one exact named local data volume. Docker's
// dynamic IDs, host volume mountpoint, and non-security profile strings are
// then frozen for every before/after Exec inspection in this attempt.
func (executor *Executor) ResolveContainer(ctx context.Context, selection Selection) (Container, error) {
	if executor == nil || executor.engine == nil || ctx == nil || len(selection.Labels) == 0 ||
		selection.VolumeName == "" || strings.Contains(selection.VolumeName, "/") ||
		len(selection.VolumeLabels) == 0 {
		return Container{}, errs.New(errs.KindValidationFailed, "managed PostgreSQL Service selection is invalid")
	}
	if !workloadimage.LocalIDValid(selection.ImageID) || selection.ImageReference == "" {
		return Container{}, errs.New(errs.KindValidationFailed, "PostgreSQL database image authority is missing")
	}
	var socket postgres16protocol.SocketVolume
	if selection.Socket != nil {
		socket = *selection.Socket
		if !socketMatchesSelection(socket, selection.Labels, selection.VolumeName) {
			return Container{}, errs.New(errs.KindValidationFailed, "PostgreSQL socket volume authority is invalid")
		}
	}
	executor.databaseImageReference, executor.databaseImageID = selection.ImageReference, selection.ImageID
	keys := make([]string, 0, len(selection.Labels))
	for key := range selection.Labels {
		keys = append(keys, key)
	}
	slices.Sort(keys)
	filters := client.Filters{}
	for _, key := range keys {
		filters = filters.Add("label", key+"="+selection.Labels[key])
	}
	listed, err := executor.engine.ContainerList(ctx, client.ContainerListOptions{Filters: filters})
	if err != nil || len(listed.Items) != 1 {
		return Container{}, errs.New(errs.KindStateConflict, "managed PostgreSQL Service container is not unique")
	}
	candidate := listed.Items[0]
	if !validDockerID(candidate.ID) || candidate.ImageID != selection.ImageID ||
		!labelsMatch(candidate.Labels, selection.Labels) {
		return Container{}, errs.New(errs.KindStateConflict, "managed PostgreSQL Service identity changed")
	}
	volume, err := executor.engine.VolumeInspect(ctx, selection.VolumeName, client.VolumeInspectOptions{})
	if err != nil || volume.Volume.Name != selection.VolumeName || volume.Volume.Driver != "local" ||
		volume.Volume.Scope != "local" || !validMountPath(volume.Volume.Mountpoint) ||
		!labelsMatch(volume.Volume.Labels, selection.VolumeLabels) {
		return Container{}, errs.New(errs.KindStateConflict, "managed PostgreSQL data volume changed")
	}
	inspected, err := executor.engine.ContainerInspect(ctx, candidate.ID, client.ContainerInspectOptions{})
	if err != nil {
		return Container{}, errs.Wrap(errs.KindInternal, err)
	}
	observed := inspected.Container
	wantedMounts := 2
	if selection.Socket != nil {
		wantedMounts++
	}
	if observed.ID != candidate.ID || observed.Image != candidate.ImageID ||
		observed.HostConfig == nil || observed.Config == nil || observed.State == nil ||
		len(observed.Mounts) != wantedMounts {
		return Container{}, errs.New(errs.KindStateConflict, "managed PostgreSQL container mounts changed")
	}
	var data, tools container.MountPoint
	mounts := make([]Mount, 0, wantedMounts)
	for _, item := range observed.Mounts {
		switch item.Destination {
		case postgresDataPath:
			data = item
		case postgres16protocol.HelperDirectoryPath:
			tools = item
		case postgres16protocol.SocketDirectory:
			if selection.Socket == nil || item.Name != socket.DockerName() {
				return Container{}, errs.New(errs.KindStateConflict, "managed PostgreSQL socket mount changed")
			}
		default:
			return Container{}, errs.New(errs.KindStateConflict, "managed PostgreSQL container has an unexpected mount")
		}
		mounts = append(mounts, Mount{Type: item.Type, Name: item.Name, Source: item.Source,
			Destination: item.Destination, Driver: item.Driver, Mode: item.Mode, RW: item.RW, Propagation: item.Propagation})
	}
	toolsDirectory, toolsErr := postgres16protocol.ToolsDirectory(executor.indexReference)
	if toolsErr != nil || tools.Type != mount.TypeBind || tools.Source != toolsDirectory || tools.RW ||
		data.Type != mount.TypeVolume || data.Name != selection.VolumeName || data.Source != volume.Volume.Mountpoint || !data.RW {
		return Container{}, errs.New(errs.KindStateConflict, "managed PostgreSQL container mounts changed")
	}
	startedAt, _ := time.Parse(time.RFC3339Nano, observed.State.StartedAt)
	expected := Container{
		ID: observed.ID, ImageID: observed.Image, Name: observed.Name,
		StartedAt:   startedAt.UTC(),
		NetworkMode: string(observed.HostConfig.NetworkMode), Runtime: observed.HostConfig.Runtime,
		AppArmorProfile: observed.AppArmorProfile,
		UsernsMode:      string(observed.HostConfig.UsernsMode),
		CgroupnsMode:    string(observed.HostConfig.CgroupnsMode),
		Labels:          selection.Labels,
		Mounts:          mounts,
		Socket:          socket,
	}
	if err := executor.attest(ctx, expected); err != nil {
		return Container{}, err
	}
	return expected, nil
}
