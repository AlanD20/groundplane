package backingfence

import (
	"context"
	"path"
	"slices"
	"strings"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/postgres16protocol"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/moby/moby/api/types/container"
	"github.com/moby/moby/api/types/network"
	"github.com/moby/moby/client"
)

func (executor *Executor) censusVolumes(
	ctx context.Context,
	target AbsenceTarget,
	volumeDir string,
	dormant *DormantCandidate,
	mysql *mysqlCensusSource,
	additional []AbsenceVolume,
) (
	map[string]AbsenceVolume, []string, error,
) {
	volumes := slices.Clone(target.RetainedVolumes)
	if candidate := target.Candidate; candidate != nil {
		volumes = append(volumes, AbsenceVolume{ID: candidate.DataVolumeID, Key: candidate.DataVolumeKey})
	}
	if dormant != nil {
		volumes = append(volumes, dormant.Volume)
	}
	dataVolumes := len(volumes)
	volumes = append(volumes, additional...)
	dataIDs := make(map[string]bool, dataVolumes)
	allowed := make(map[string]AbsenceVolume, len(volumes))
	keys := make(map[string]struct{}, len(volumes))
	for index, volume := range volumes {
		name := "gp_vol_" + strings.ToLower(volume.ID)
		_, duplicateID := allowed[name]
		_, duplicateKey := keys[volume.Key]
		if ids.Validate(ids.KindVolume, volume.ID) != nil || !validComposeKey(volume.Key) || duplicateID ||
			duplicateKey {
			return nil, nil, errs.New(
				errs.KindValidationFailed,
				"database absence census contains invalid or overlapping data volumes",
			)
		}
		allowed[name], keys[volume.Key] = volume, struct{}{}
		if index < dataVolumes {
			dataIDs[volume.ID] = true
		}
	}
	listed, err := executor.docker.VolumeList(ctx, client.VolumeListOptions{})
	if err != nil || len(listed.Warnings) != 0 {
		return nil, nil, censusConflict("database absence census could not enumerate local Docker volumes", err)
	}
	observed := make([]string, 0, len(allowed))
	seen := make(map[string]struct{}, len(allowed))
	var privateSourceSeen bool
	for _, volume := range listed.Items {
		if mysql != nil && volume.Name == mysql.dataVolume {
			if privateSourceSeen || !mysql.matchesVolume(volume) {
				return nil, nil, invalidMySQLAbsenceCensus()
			}
			privateSourceSeen = true
			allowed[volume.Name] = AbsenceVolume{}
			continue
		}
		requested, expected := allowed[volume.Name]
		relatedBind := insideBackingDirectory(volume.Options["device"], volumeDir)
		if mysql != nil {
			relatedBind = relatedBind || mysqlWritablePathOverlaps(volume.Options["device"], volumeDir) ||
				mysqlWritablePathOverlaps(volume.Options["device"], mysql.mountpoint)
		}
		if !expected && !relatedOwner(volume.Labels, target) && !relatedBind {
			continue
		}
		// Data volume identities and backing paths survive runtime removal.
		// Other owned volumes may include a private socket volume without data
		// storage. An unrelated local bind into this directory is ambiguous.
		if mysql == nil && !expected && volume.Labels["com.groundplane.kind"] == postgres16protocol.SocketVolumeKind {
			dataID := volume.Labels["com.groundplane.data-volume-id"]
			socket, err := postgres16protocol.OpenSocketVolumeName(
				target.EnvironmentID,
				volume.Labels["com.groundplane.service-id"],
				dataID,
				volume.Name,
			)
			if err == nil && (dataID == "" || dataIDs[dataID]) && socket.MatchesDockerLabels(volume.Labels) &&
				volume.Driver == "local" && volume.Scope == "local" &&
				len(volume.Options) == 0 {
				allowed[volume.Name] = AbsenceVolume{}
				continue
			}
		}
		if !expected || volume.Driver != "local" || volume.Scope != "local" || len(volume.Options) != 3 ||
			!scopeResource(
				volume.Labels,
				target,
				"volume",
			) || volume.Labels["com.docker.compose.volume"] != requested.Key ||
			volume.Options["type"] != "none" || volume.Options["o"] != "bind" ||
			volume.Options["device"] != path.Join(volumeDir, requested.Key) {
			return nil, nil, errs.New(
				errs.KindStateConflict,
				"database absence census found an unexpected data volume or storage path",
			)
		}
		if _, duplicate := seen[volume.Name]; duplicate {
			return nil, nil, errs.New(errs.KindStateConflict, "database absence census found a duplicate data volume")
		}
		seen[volume.Name] = struct{}{}
		observed = append(observed, requested.ID)
	}
	if mysql != nil && !privateSourceSeen {
		return nil, nil, invalidMySQLAbsenceCensus()
	}
	slices.Sort(observed)
	return allowed, observed, nil
}

func insideBackingDirectory(source, volumeDir string) bool {
	return path.IsAbs(source) &&
		(path.Clean(source) == volumeDir || strings.HasPrefix(path.Clean(source), volumeDir+"/"))
}

func usesBackingVolume(mounts []container.MountPoint, volumes map[string]AbsenceVolume, volumeDir string) bool {
	for _, mount := range mounts {
		if _, uses := volumes[mount.Name]; uses || insideBackingDirectory(mount.Source, volumeDir) {
			return true
		}
	}
	return false
}

func (executor *Executor) attestIsolatedCandidate(
	ctx context.Context,
	candidate Target,
	private network.Inspect,
	policy *RestartPolicy,
) error {
	observed, err := executor.Inspect(ctx, candidate)
	if err != nil {
		return err
	}
	wantDisabled := policy == nil || policy.Name == "no"
	if observed.Status != Running || observed.RestartDisabled != wantDisabled || private.ID == "" {
		return errs.New(
			errs.KindStateConflict,
			"prepared database candidate is not running on a durable private boundary",
		)
	}
	result, err := executor.docker.ContainerInspect(ctx, candidate.ContainerID, client.ContainerInspectOptions{})
	if err != nil {
		return censusConflict("prepared database candidate lost its Docker identity", err)
	}
	inspect := result.Container
	if inspect.ID != candidate.ContainerID || inspect.Image != candidate.ImageID || inspect.Config == nil ||
		inspect.State == nil ||
		inspect.HostConfig == nil ||
		inspect.NetworkSettings == nil ||
		len(inspect.NetworkSettings.Networks) != 1 ||
		!sameRuntimeLabels(inspect.Config.Labels, candidate) ||
		inspect.HostConfig.PublishAllPorts {
		return errs.New(errs.KindStateConflict, "prepared database candidate can no longer be proved private")
	}
	state, err := inspectState(candidate, inspect.State, inspect.HostConfig.RestartPolicy)
	if err != nil || state.Status != Running || state.RestartDisabled != wantDisabled {
		return censusConflict("prepared database candidate runtime changed during census", err)
	}
	for _, published := range inspect.HostConfig.PortBindings {
		if len(published) != 0 {
			return errs.New(errs.KindStateConflict, "prepared database candidate has a published host port")
		}
	}
	member, present := private.Containers[inspect.ID]
	endpoint := inspect.NetworkSettings.Networks[private.Name]
	if !present || endpoint == nil || endpoint.NetworkID != private.ID || !lowerHexID(member.EndpointID) ||
		endpoint.EndpointID != member.EndpointID || !endpoint.IPAddress.Is4() || !endpoint.IPAddress.IsPrivate() ||
		endpoint.IPAddress != member.IPv4Address.Addr() {
		return errs.New(
			errs.KindStateConflict,
			"prepared database candidate is not exclusively attached to its sealed private bridge",
		)
	}
	return ctx.Err()
}
