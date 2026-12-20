package backingfence

import (
	"context"
	"encoding/hex"
	"path"
	"strings"
	"time"

	"github.com/moby/moby/api/types/container"
	"github.com/moby/moby/api/types/mount"
	"github.com/moby/moby/api/types/network"
	"github.com/moby/moby/api/types/volume"
	"github.com/moby/moby/client"
)

// mysqlCensusSource admits only the retained private source for the verified
// stopped transfer. It is never exempt from the no-writer invariant.
type mysqlCensusSource struct {
	containerID, dataVolume, privateID, privateName, mountpoint, createdAt, imageID string
	startedAt, finishedAt                                                           time.Time
}

func openMySQLAbsenceSource(input MySQLDirectFenceInput) (mysqlCensusSource, error) {
	stop := input.Adopted.Intent.Source
	launch, source := stop.Intent.Launch, stop.Intent.Storage
	stem := "gp-mysql-green-" + strings.ToLower(input.Attempt.ID)
	digest, err := input.Origin.Digest()
	if err != nil || !lowerHexID(launch.ContainerID) || !lowerHexID(launch.NetworkID) ||
		launch.ContainerID == input.Dormant.ContainerID || launch.DataVolume != stem+"-data" ||
		launch.RequestSHA256 != hex.EncodeToString(digest[:]) || source.VolumeName != launch.DataVolume ||
		!path.IsAbs(source.Mountpoint) || source.Mountpoint != path.Clean(source.Mountpoint) ||
		mysqlWritablePathOverlaps(source.Mountpoint, input.Adopted.Intent.Target.AuthorizedVolumeDir) ||
		source.Device == input.Dormant.DataDevice && source.Inode == input.Dormant.DataInode ||
		!stop.RequiresManagedVolumeTransfer || !stop.FinishedAt.After(stop.Intent.Restored.Boot.Runtime.StartedAt) {
		return mysqlCensusSource{}, invalidMySQLAbsenceCensus()
	}
	return mysqlCensusSource{
		containerID: launch.ContainerID,
		dataVolume:  launch.DataVolume,
		privateID:   launch.NetworkID,
		privateName: stem + "-private",
		mountpoint:  source.Mountpoint,
		createdAt:   source.VolumeCreatedAt,
		imageID:     input.Origin.ImageID,
		startedAt:   stop.Intent.Restored.Boot.Runtime.StartedAt,
		finishedAt:  stop.FinishedAt,
	}, nil
}

func (source mysqlCensusSource) matchesVolume(data volume.Volume) bool {
	return data.Name == source.dataVolume && data.Driver == "local" && data.Scope == "local" &&
		len(data.Options) == 0 &&
		data.Mountpoint == source.mountpoint &&
		data.CreatedAt == source.createdAt
}

func (source mysqlCensusSource) relatedMount(mounts []container.MountPoint, directory string) bool {
	for _, entry := range mounts {
		if entry.Name == source.dataVolume || entry.Type == mount.TypeBind && entry.RW &&
			(mysqlWritablePathOverlaps(entry.Source, directory) || mysqlWritablePathOverlaps(entry.Source, source.mountpoint)) {
			return true
		}
	}
	return false
}

func mysqlWritablePathOverlaps(observed, target string) bool {
	if !path.IsAbs(observed) || !path.IsAbs(target) {
		return false
	}
	observed = path.Clean(observed)
	return observed == "/" || observed == target || strings.HasPrefix(observed, target+"/") ||
		strings.HasPrefix(target, observed+"/")
}

func (source mysqlCensusSource) attest(ctx context.Context, executor *Executor, consumer network.Inspect) error {
	result, err := executor.docker.ContainerInspect(ctx, source.containerID, client.ContainerInspectOptions{})
	if err != nil {
		return censusConflict("retained MySQL source could not be inspected", err)
	}
	observed := result.Container
	if !source.matchesStopped(observed, consumer) {
		return invalidMySQLAbsenceCensus()
	}
	return ctx.Err()
}

func (source mysqlCensusSource) matchesStopped(observed container.InspectResponse, consumer network.Inspect) bool {
	state, host, settings := observed.State, observed.HostConfig, observed.NetworkSettings
	_, joined := consumer.Containers[source.containerID]
	if joined || observed.ID != source.containerID || observed.Image != source.imageID || observed.Config == nil ||
		state == nil || host == nil || settings == nil || state.Status != container.StateExited || state.Running || state.Pid != 0 ||
		state.Paused || state.Restarting || state.Dead || state.OOMKilled || state.ExitCode != 0 || state.Error != "" ||
		observed.RestartCount != 0 || host.Privileged || host.AutoRemove || host.PublishAllPorts || len(host.PortBindings) != 0 ||
		host.RestartPolicy.MaximumRetryCount != 0 || host.RestartPolicy.Name != "" && host.RestartPolicy.Name != container.RestartPolicyDisabled ||
		string(
			host.NetworkMode,
		) != source.privateID || host.NetworkMode == container.NetworkMode(consumer.ID) || settings.SandboxID != "" ||
		settings.SandboxKey != "" || len(settings.Networks) > 1 {
		return false
	}
	started, startErr := time.Parse(time.RFC3339Nano, state.StartedAt)
	finished, finishErr := time.Parse(time.RFC3339Nano, state.FinishedAt)
	if startErr != nil || finishErr != nil || !started.Equal(source.startedAt) || !finished.Equal(source.finishedAt) {
		return false
	}
	for name, endpoint := range settings.Networks {
		if name != source.privateName || endpoint == nil ||
			(endpoint.NetworkID != "" && endpoint.NetworkID != source.privateID) ||
			endpoint.EndpointID != "" ||
			endpoint.IPAddress.IsValid() ||
			endpoint.GlobalIPv6Address.IsValid() ||
			endpoint.Gateway.IsValid() ||
			endpoint.IPv6Gateway.IsValid() {
			return false
		}
	}
	for _, ports := range settings.Ports {
		if len(ports) != 0 {
			return false
		}
	}
	return true
}
