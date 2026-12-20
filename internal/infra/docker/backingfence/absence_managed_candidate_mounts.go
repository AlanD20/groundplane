package backingfence

import (
	"context"
	"encoding/hex"
	"path"
	"slices"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/postgres16protocol"
	"github.com/AlanD20/groundplane/internal/infra/docker/postgresruntime"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"github.com/moby/moby/api/types/container"
	"github.com/moby/moby/api/types/mount"
	"github.com/moby/moby/client"
)

func (executor *Executor) managedMissingCandidateMountCheck(
	scope backingchange.ManagedPostgresPredecessorAbsence,
	target AbsenceTarget,
	artifact *agentpb.ComposeArtifact,
	service *agentpb.ComposeService,
	candidate executionplan.DormantBackingCandidate,
) (func(context.Context, string, string, []string) error, error) {
	extras, err := executionplan.BackingPostgresAdditionalVolumes(artifact, service, candidate.DataVolumeID)
	if err != nil {
		return nil, err
	}
	settings, err := executionplan.OpenBackingPostgresTuning(artifact, service)
	if err != nil {
		return nil, err
	}
	socket, err := postgres16protocol.SelectSocketVolume(artifact, service)
	if err != nil || socket == nil {
		return nil, invalidDormantCandidateCensus()
	}
	tools, err := postgres16protocol.ToolsDirectory(service.GetPostgresToolsImage())
	if err != nil {
		return nil, err
	}
	for _, extra := range extras {
		if !scope.OwnsAdditionalVolume(backingchange.RetainedPredecessorVolume{
			ID: extra.VolumeID, Key: extra.Volume.GetComposeName(),
		}) {
			return nil, invalidDormantCandidateCensus()
		}
	}
	return func(ctx context.Context, id, directory string, observed []string) error {
		if id != candidate.ContainerID || !slices.Contains(observed, candidate.DataVolumeID) {
			return invalidDormantCandidateCensus()
		}
		result, err := executor.docker.ContainerInspect(ctx, id, client.ContainerInspectOptions{})
		if err != nil {
			return censusConflict("Managed PostgreSQL candidate mounted storage could not be inspected", err)
		}
		entry := result.Container
		if entry.ID != id || entry.Config == nil || entry.HostConfig == nil || entry.HostConfig.Privileged ||
			entry.Config.Labels["com.docker.compose.config-hash"] != hex.EncodeToString(candidate.ConfigSHA256[:]) ||
			len(entry.Mounts) != 3+len(extras) {
			return invalidDormantCandidateCensus()
		}
		seen := make(map[string]bool, len(entry.Mounts))
		for _, mounted := range entry.Mounts {
			if seen[mounted.Destination] {
				return invalidDormantCandidateCensus()
			}
			seen[mounted.Destination] = true
			switch mounted.Destination {
			case Postgres.DataPath():
				if mounted.Type != mount.TypeVolume || mounted.Name != candidate.DataDockerName || !mounted.RW {
					return invalidDormantCandidateCensus()
				}
			case postgres16protocol.SocketDirectory:
				if mounted.Type != mount.TypeVolume || mounted.Name != socket.DockerName() || !mounted.RW {
					return invalidDormantCandidateCensus()
				}
			case postgres16protocol.HelperDirectoryPath:
				if mounted.Type != mount.TypeBind || mounted.Source != tools || mounted.RW {
					return invalidDormantCandidateCensus()
				}
			default:
				index := slices.IndexFunc(extras, func(extra executionplan.BackingPostgresVolumeMount) bool {
					return extra.Target == mounted.Destination
				})
				if index < 0 {
					return invalidDormantCandidateCensus()
				}
				if err := executor.attestManagedMissingNamedVolume(
					ctx,
					target,
					directory,
					mounted,
					extras[index],
					observed,
				); err != nil {
					return err
				}
			}
		}
		if postgresruntime.RequiresInspection(settings) {
			if err := postgresruntime.Confirm(ctx, id, entry, settings); err != nil {
				return err
			}
		}
		return ctx.Err()
	}, nil
}

func (executor *Executor) attestManagedMissingNamedVolume(ctx context.Context, target AbsenceTarget, directory string,
	mounted container.MountPoint, expected executionplan.BackingPostgresVolumeMount, observed []string,
) error {
	name, key := expected.Volume.GetDockerName(), expected.Volume.GetComposeName()
	if mounted.Type != mount.TypeVolume || mounted.Driver != "local" || mounted.Name != name ||
		mounted.RW == expected.ReadOnly || !slices.Contains(observed, expected.VolumeID) {
		return invalidDormantCandidateCensus()
	}
	result, err := executor.docker.VolumeInspect(ctx, name, client.VolumeInspectOptions{})
	if err != nil {
		return censusConflict("Managed PostgreSQL candidate named Volume could not be inspected", err)
	}
	volume := result.Volume
	if volume.Name != name || volume.Driver != "local" || volume.Scope != "local" ||
		volume.Mountpoint != mounted.Source || !scopeResource(volume.Labels, target, "volume") ||
		volume.Labels["com.docker.compose.volume"] != key || len(volume.Options) != 3 || volume.Options["type"] != "none" ||
		volume.Options["o"] != "bind" || volume.Options["device"] != path.Join(directory, key) {
		return invalidDormantCandidateCensus()
	}
	return nil
}
