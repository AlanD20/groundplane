package postgres16execution

import (
	"context"
	"path"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"github.com/moby/moby/api/types/container"
	"github.com/moby/moby/api/types/mount"
	"github.com/moby/moby/client"

	"github.com/AlanD20/groundplane/internal/common/postgres16protocol"
	"github.com/AlanD20/groundplane/pkg/errs"
)

var protectedPaths = []string{
	"/usr/bin/env",
	postgres16protocol.HelperDirectoryPath,
	postgres16protocol.HelperPath,
	postgres16protocol.ClientGatePath,
	postgres16protocol.PGDumpPath,
	postgres16protocol.PGRestorePath,
	postgres16protocol.PSQLPath,
	postgres16protocol.StateDirectoryPath,
	postgres16protocol.ManagedReleaseManifestPath,
	postgres16protocol.SocketDirectory,
	"/run/postgresql",
	"/proc",
	"/dev/null",
}

func (executor *Executor) attest(ctx context.Context, expected Container) error {
	if !validDockerID(expected.ID) || expected.Name == "" || expected.NetworkMode == "" ||
		len(expected.Labels) == 0 || !validExpectedMounts(expected) ||
		expected.ImageID != executor.databaseImageID {
		return errs.New(errs.KindValidationFailed, "managed PostgreSQL container authority is invalid")
	}
	image, err := executor.engine.ImageInspect(ctx, expected.ImageID)
	if err != nil {
		return errs.Wrap(errs.KindInternal, err)
	}
	if image.ID != expected.ImageID || image.Os != executor.manifest.OS ||
		image.Architecture != executor.manifest.Architecture ||
		(executor.manifest.Architecture == "amd64" && image.Variant != "" ||
			executor.manifest.Architecture == "arm64" && image.Variant != "" && image.Variant != "v8") ||
		image.Descriptor != nil && image.Descriptor.Size <= 0 {
		return errs.New(errs.KindStateConflict, "managed PostgreSQL release image changed")
	}
	inspected, err := executor.engine.ContainerInspect(ctx, expected.ID, client.ContainerInspectOptions{})
	if err != nil {
		return errs.Wrap(errs.KindInternal, err)
	}
	observed := inspected.Container
	if observed.ID != expected.ID || observed.Name != expected.Name || observed.Image != expected.ImageID ||
		observed.Platform != executor.manifest.OS || observed.Config == nil ||
		(observed.Config.Image != executor.databaseImageReference &&
			observed.Config.Image != expected.ImageID) ||
		observed.Config.Tty || !labelsMatch(observed.Config.Labels, expected.Labels) ||
		observed.State == nil || !observed.State.Running || observed.State.Paused ||
		observed.State.Restarting || observed.State.Dead || observed.HostConfig == nil ||
		observed.AppArmorProfile != expected.AppArmorProfile ||
		!validRootProfile(observed.HostConfig, expected) ||
		!sameMounts(observed.Mounts, expected.Mounts) {
		return errs.New(errs.KindStateConflict, "managed PostgreSQL container identity changed")
	}
	if !expected.StartedAt.IsZero() {
		startedAt, err := time.Parse(time.RFC3339Nano, observed.State.StartedAt)
		if err != nil || !startedAt.Equal(expected.StartedAt) {
			return errs.New(errs.KindStateConflict, "managed PostgreSQL container start changed")
		}
	}
	if observed.ImageManifestDescriptor != nil {
		descriptor := observed.ImageManifestDescriptor
		if descriptor.Size <= 0 ||
			descriptor.Platform != nil &&
				(descriptor.Platform.OS != executor.manifest.OS ||
					descriptor.Platform.Architecture != executor.manifest.Architecture) {
			return errs.New(errs.KindStateConflict, "managed PostgreSQL container manifest changed")
		}
	}
	for _, item := range expected.Mounts {
		if item.Destination != postgres16protocol.SocketDirectory {
			continue
		}
		volume, err := executor.engine.VolumeInspect(ctx, item.Name, client.VolumeInspectOptions{})
		if err != nil || volume.Volume.Name != item.Name || volume.Volume.Driver != "local" ||
			volume.Volume.Scope != "local" || volume.Volume.Mountpoint != item.Source || len(volume.Volume.Options) != 0 ||
			!expected.Socket.MatchesDockerLabels(volume.Volume.Labels) {
			return errs.New(errs.KindStateConflict, "managed PostgreSQL socket volume changed")
		}
	}
	return nil
}

func validRootProfile(host *container.HostConfig, expected Container) bool {
	if host.Privileged || host.ReadonlyRootfs || string(host.NetworkMode) != expected.NetworkMode ||
		host.Runtime != expected.Runtime || string(host.UsernsMode) != expected.UsernsMode ||
		string(host.CgroupnsMode) != expected.CgroupnsMode ||
		len(host.GroupAdd) != 0 || len(host.VolumesFrom) != 0 ||
		expected.NetworkMode == "host" || strings.HasPrefix(expected.NetworkMode, "container:") ||
		string(host.PidMode) == "host" || strings.HasPrefix(string(host.PidMode), "container:") ||
		string(host.IpcMode) == "host" || strings.HasPrefix(string(host.IpcMode), "container:") ||
		!sameCapabilities(host.CapDrop, []string{"ALL"}) ||
		!sameCapabilities(host.CapAdd, postgres16protocol.ManagedRootCapabilities()) ||
		!sameSet(host.SecurityOpt, postgres16protocol.ManagedContainerSecurityOptions()) {
		return false
	}
	return true
}

func labelsMatch(observed, expected map[string]string) bool {
	if len(expected) == 0 {
		return false
	}
	for key, value := range expected {
		actual, present := observed[key]
		if !present || actual != value {
			return false
		}
	}
	return true
}

func validExpectedMounts(expected Container) bool {
	seen := make(map[string]struct{}, len(expected.Mounts))
	var dataName string
	for _, item := range expected.Mounts {
		if !validMountPath(item.Destination) || mountShadowsProtected(item.Destination) &&
			!validToolingMount(item) && !validSocketMount(item, expected.Socket) {
			return false
		}
		if _, exists := seen[item.Destination]; exists {
			return false
		}
		seen[item.Destination] = struct{}{}
		if item.Destination == postgresDataPath && item.Type == mount.TypeVolume {
			dataName = item.Name
		}
	}
	_, hasSocket := seen[postgres16protocol.SocketDirectory]
	if !hasSocket {
		return expected.Socket == (postgres16protocol.SocketVolume{})
	}
	return socketMatchesSelection(expected.Socket, expected.Labels, dataName)
}

func sameMounts(observed []container.MountPoint, expected []Mount) bool {
	if len(observed) != len(expected) {
		return false
	}
	byDestination := make(map[string]Mount, len(expected))
	for _, item := range expected {
		byDestination[item.Destination] = item
	}
	seen := make(map[string]struct{}, len(observed))
	for _, item := range observed {
		if _, duplicate := seen[item.Destination]; duplicate {
			return false
		}
		seen[item.Destination] = struct{}{}
		claim, ok := byDestination[item.Destination]
		if !ok || !validMountPath(item.Destination) ||
			claim.Type != item.Type ||
			claim.Name != item.Name ||
			claim.Source != item.Source ||
			claim.Driver != item.Driver ||
			claim.Mode != item.Mode ||
			claim.RW != item.RW ||
			claim.Propagation != item.Propagation {
			return false
		}
	}
	return true
}

func validMountPath(value string) bool {
	return strings.HasPrefix(value, "/") && value == path.Clean(value)
}

func validToolingMount(value Mount) bool {
	return value.Type == mount.TypeBind && !value.RW && value.Destination == postgres16protocol.HelperDirectoryPath &&
		filepath.Dir(value.Source) == postgres16protocol.HostToolsRoot && validDockerID(filepath.Base(value.Source))
}

func socketMatchesSelection(socket postgres16protocol.SocketVolume, labels map[string]string, dataName string) bool {
	return socket.Validate() == nil && socket.EnvironmentID == labels["com.groundplane.environment-id"] &&
		socket.ServiceID == labels["com.groundplane.service-id"] && socket.ProjectName() == labels["com.docker.compose.project"] &&
		socket.DockerName() != dataName &&
		(socket.DataVolumeID == "" || dataName == "gp_vol_"+strings.ToLower(socket.DataVolumeID))
}

func validSocketMount(value Mount, socket postgres16protocol.SocketVolume) bool {
	if value.Destination != postgres16protocol.SocketDirectory || value.Type != mount.TypeVolume ||
		value.Driver != "local" || !value.RW || !validMountPath(value.Source) {
		return false
	}
	return socket.Validate() == nil && value.Name == socket.DockerName()
}

func mountShadowsProtected(destination string) bool {
	if destination == "/" {
		return true
	}
	for _, protected := range protectedPaths {
		if destination == protected || strings.HasPrefix(protected, destination+"/") ||
			(protected == postgres16protocol.StateDirectoryPath || protected == postgres16protocol.SocketDirectory || protected == "/run/postgresql") &&
				strings.HasPrefix(destination, protected+"/") {
			return true
		}
	}
	return false
}

func sameSet(left, right []string) bool {
	if len(left) != len(right) {
		return false
	}
	left = slices.Clone(left)
	right = slices.Clone(right)
	slices.Sort(left)
	slices.Sort(right)
	return slices.Equal(left, right)
}

func sameCapabilities(observed, expected []string) bool {
	// Docker prefixes inspected Linux capability names; Compose accepts short names.
	normalized := slices.Clone(observed)
	for index, value := range normalized {
		normalized[index] = strings.TrimPrefix(value, "CAP_")
	}
	return sameSet(normalized, expected)
}

func validDockerID(value string) bool {
	if len(value) != 64 {
		return false
	}
	for _, letter := range value {
		if letter < '0' || letter > '9' && (letter < 'a' || letter > 'f') {
			return false
		}
	}
	return true
}
