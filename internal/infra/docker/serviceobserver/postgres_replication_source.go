package serviceobserver

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"path"
	"strconv"
	"strings"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/environmentpath"
	"github.com/AlanD20/groundplane/internal/common/serviceobservation"
	"github.com/AlanD20/groundplane/internal/infra/docker/composehelper"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"github.com/moby/moby/api/types/container"
	"github.com/moby/moby/api/types/mount"
	"github.com/moby/moby/client"
)

type postgresReplicationVolumeReader interface {
	VolumeInspect(context.Context, string, client.VolumeInspectOptions) (client.VolumeInspectResult, error)
}

type postgresReplicationSourceReader struct {
	volumes     postgresReplicationVolumeReader
	volumeRoot  string
	readStorage func(context.Context, string, backingchange.FenceTarget) (composehelper.PostgresDataIdentity, error)
}

type postgresReplicationSourceSnapshot struct {
	target    backingchange.FenceTarget
	dataMount container.MountPoint
	config    [sha256.Size]byte
	process   int
}

func (observer *Observer) observePostgresReplicationSource(
	ctx context.Context,
	target *agentpb.ServiceObservationTarget,
	observed container.InspectResponse,
	generation *agentpb.PostgresGenerationObservation,
) *agentpb.PostgresReplicationSourceObservation {
	source := observer.postgresSource
	if source == nil {
		return nil
	}
	first, ok := postgresReplicationSourceSnapshotFromInspect(target, observed, generation)
	if !ok {
		return nil
	}
	volume, ok := source.inspectVolume(ctx, first)
	if !ok {
		return nil
	}
	storage, err := source.readStorage(ctx, source.volumeRoot, first.target)
	if err != nil || storage.Device == 0 || storage.Inode == 0 || ctx.Err() != nil {
		return nil
	}
	again, err := observer.engine.ContainerInspect(ctx, first.target.ContainerID, client.ContainerInspectOptions{})
	if err != nil {
		return nil
	}
	secondGeneration := postgresGenerationFromInspect(target.GetPostgresGenerationProbe(), again.Container)
	second, ok := postgresReplicationSourceSnapshotFromInspect(target, again.Container, secondGeneration)
	if !ok || second != first {
		return nil
	}
	refreshedVolume, ok := source.inspectVolume(ctx, second)
	if !ok || refreshedVolume != volume {
		return nil
	}
	reopened, err := source.readStorage(ctx, source.volumeRoot, second.target)
	if err != nil || reopened != storage || ctx.Err() != nil {
		return nil
	}
	return &agentpb.PostgresReplicationSourceObservation{
		ConfigSha256: first.config[:],
		DataDevice:   storage.Device,
		DataInode:    storage.Inode,
	}
}

func postgresReplicationSourceSnapshotFromInspect(
	target *agentpb.ServiceObservationTarget,
	observed container.InspectResponse,
	generation *agentpb.PostgresGenerationObservation,
) (postgresReplicationSourceSnapshot, bool) {
	var zero postgresReplicationSourceSnapshot
	probe := target.GetPostgresGenerationProbe()
	source := probe.GetReplicationSource()
	state := observed.State
	if source == nil || generation == nil || observed.Config == nil || observed.HostConfig == nil || state == nil ||
		observed.ID != probe.ContainerId || observed.Image != probe.LocalImageId || state.Status != container.StateRunning ||
		!state.Running || state.Pid <= 0 || state.Paused || state.Restarting || state.Dead ||
		!postgresReplicationSourceHealthy(observed.Config, state) {
		return zero, false
	}
	labels := observed.Config.Labels
	number, valid := serviceobservation.WorkloadReplica(labels, target)
	if !valid || number != 1 {
		return zero, false
	}
	render, err := strconv.ParseUint(labels["com.groundplane.render-generation"], 10, 64)
	if err != nil {
		return zero, false
	}
	fence := backingchange.FenceTarget{
		Engine:           backingchange.Postgres,
		ContainerID:      observed.ID,
		ImageID:          observed.Image,
		StartedAt:        generation.StartedAt.AsTime(),
		ProjectID:        probe.ProjectId,
		EnvironmentID:    target.EnvironmentId,
		ServiceID:        target.ServiceId,
		ComposeName:      labels["com.docker.compose.service"],
		AppliedPlanID:    labels["com.groundplane.plan-id"],
		RenderGeneration: render,
		DataVolumeID:     source.VolumeId,
		DataVolumeKey:    source.VolumeKey,
		RestartPolicy: backingchange.RestartPolicy{
			Name:              generation.RestartPolicy,
			MaximumRetryCount: observed.HostConfig.RestartPolicy.MaximumRetryCount,
		},
	}
	if fence.Validate() != nil || !postgresReplicationSourcePGData(observed.Config.Env, fence.Engine.DataPath()) {
		return zero, false
	}
	hash := labels["com.docker.compose.config-hash"]
	config, err := hex.DecodeString(hash)
	if err != nil || len(config) != sha256.Size || hex.EncodeToString(config) != hash ||
		([sha256.Size]byte(config) == zero.config) {
		return zero, false
	}
	dataMount, ok := postgresReplicationSourceMount(observed.Mounts, fence)
	if !ok {
		return zero, false
	}
	return postgresReplicationSourceSnapshot{
		target:    fence,
		dataMount: dataMount,
		config:    [sha256.Size]byte(config),
		process:   state.Pid,
	}, true
}

func postgresReplicationSourceHealthy(config *container.Config, state *container.State) bool {
	if state.Health != nil {
		return state.Health.Status == container.Healthy
	}
	health := config.Healthcheck
	return health == nil || len(health.Test) == 0 || health.Test[0] == "NONE"
}

func postgresReplicationSourcePGData(environment []string, destination string) bool {
	seen := false
	for _, entry := range environment {
		if entry == "PGDATA" {
			return false
		}
		if value, ok := strings.CutPrefix(entry, "PGDATA="); ok {
			if seen || value != destination {
				return false
			}
			seen = true
		}
	}
	return true
}

func postgresReplicationSourceMount(
	mounts []container.MountPoint,
	target backingchange.FenceTarget,
) (container.MountPoint, bool) {
	name, destination := "gp_vol_"+strings.ToLower(target.DataVolumeID), target.Engine.DataPath()
	var selected container.MountPoint
	for _, current := range mounts {
		clean := path.Clean(current.Destination)
		if clean != destination {
			if clean == "/" || strings.HasPrefix(clean, destination+"/") || strings.HasPrefix(destination, clean+"/") ||
				current.Name == name {
				return container.MountPoint{}, false
			}
			continue
		}
		if selected.Name != "" || current.Destination != destination || current.Type != mount.TypeVolume ||
			current.Name != name || current.Driver != "local" || !current.RW ||
			!path.IsAbs(current.Source) || path.Clean(current.Source) != current.Source || current.Source == "/" {
			return container.MountPoint{}, false
		}
		selected = current
	}
	return selected, selected.Name != ""
}

func (source postgresReplicationSourceReader) inspectVolume(
	ctx context.Context,
	snapshot postgresReplicationSourceSnapshot,
) (string, bool) {
	target, selected := snapshot.target, snapshot.dataMount
	directory, err := environmentpath.Derive(
		source.volumeRoot,
		environmentpath.Scope{ProjectKind: environmentpath.ProjectKindBacking,
			ProjectID: target.ProjectID, EnvironmentID: target.EnvironmentID},
	)
	if err != nil {
		return "", false
	}
	inspected, err := source.volumes.VolumeInspect(ctx, selected.Name, client.VolumeInspectOptions{})
	if err != nil || ctx.Err() != nil {
		return "", false
	}
	volume := inspected.Volume
	labels := volume.Labels
	if volume.Name != selected.Name || volume.Driver != "local" || volume.Scope != "local" ||
		volume.ClusterVolume != nil ||
		volume.Mountpoint != selected.Source ||
		labels["com.groundplane.managed"] != "true" ||
		labels["com.groundplane.kind"] != "volume" ||
		labels["com.groundplane.project-id"] != target.ProjectID ||
		labels["com.groundplane.environment-id"] != target.EnvironmentID ||
		labels["com.groundplane.tenant-id"] != "" ||
		labels["com.docker.compose.project"] != "gp-"+strings.ToLower(target.EnvironmentID) ||
		labels["com.docker.compose.volume"] != target.DataVolumeKey ||
		len(volume.Options) != 3 ||
		volume.Options["type"] != "none" ||
		volume.Options["o"] != "bind" ||
		volume.Options["device"] != path.Join(directory, target.DataVolumeKey) {
		return "", false
	}
	return volume.CreatedAt, true
}
