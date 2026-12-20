package mysqlrestorecandidate

import (
	"context"
	"path/filepath"
	"strconv"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/moby/moby/api/types/container"
	"github.com/moby/moby/api/types/mount"
	"github.com/moby/moby/api/types/volume"
	"github.com/moby/moby/client"
)

// DormantManagedStorage names the exact Compose container that owns the
// already-adopted volume. It identifies an unstarted container only.
type DormantManagedStorage struct {
	ContainerID       string
	PlanID            string
	ComposeProject    string
	ComposeService    string
	ConsumerNetwork   string
	ConsumerNetworkID string
	ComposeConfigHash string
	ConfigImage       string
	RenderGeneration  uint64
}

// VerifyDormantTransferredStorage rechecks bytes and UUID after the managed
// Volume is bound to the exact unstarted serving container. The bound version
// never creates or starts that container and refuses additional consumers.
func (executor *Executor) VerifyDormantTransferredStorage(
	ctx context.Context,
	request Request,
	expected StorageTransferEvidence,
	dormant DormantManagedStorage,
) error {
	if !validDormantManagedStorage(expected, dormant) {
		return invalid("MySQL dormant storage requires an exact separate Compose candidate")
	}
	return executor.verifyStorageReadback(ctx, request, expected, func(ctx context.Context) error {
		if err := executor.checkStoppedTransferSource(ctx, request, expected.Intent.Source, expected.Intent.Target); err != nil {
			return err
		}
		return executor.checkDormantTransferBinding(ctx, request, expected, dormant)
	})
}

func validDormantManagedStorage(expected StorageTransferEvidence, dormant DormantManagedStorage) bool {
	return dockerID.MatchString(dormant.ContainerID) &&
		dormant.ContainerID != expected.Intent.Source.Intent.Launch.ContainerID &&
		ids.Validate(ids.KindPlan, dormant.PlanID) == nil &&
		dormant.ComposeProject != "" &&
		dormant.ComposeService != "" &&
		dormant.ConsumerNetwork != "" &&
		dockerID.MatchString(dormant.ConsumerNetworkID) &&
		dockerID.MatchString(dormant.ComposeConfigHash) &&
		dormant.ConfigImage != "" &&
		dormant.RenderGeneration > 0
}

func (executor *Executor) checkDormantTransferBinding(
	ctx context.Context,
	request Request,
	expected StorageTransferEvidence,
	dormant DormantManagedStorage,
) error {
	selected, err := executor.docker.NetworkInspect(ctx, dormant.ConsumerNetworkID, client.NetworkInspectOptions{})
	network, target := selected.Network, expected.Intent.Target
	if err != nil || network.ID != dormant.ConsumerNetworkID || network.Name != dormant.ConsumerNetwork ||
		network.Driver != "bridge" || network.Scope != "local" ||
		network.Labels[managedLabel] != "true" || network.Labels[typeLabel] != "network" ||
		network.Labels["com.groundplane.project-id"] != target.BackingServiceID ||
		network.Labels["com.groundplane.environment-id"] != target.EnvironmentID ||
		network.Labels["com.groundplane.tenant-id"] != "" {
		return stateError(ctx, "MySQL dormant consumer network differs from the reviewed managed Zone")
	}
	data, err := executor.docker.VolumeInspect(ctx, expected.DockerVolume, client.VolumeInspectOptions{})
	if err != nil || !matchesDormantTransferVolume(data.Volume, expected, dormant) {
		return stateError(ctx, "MySQL dormant data volume differs from its owned managed bind")
	}
	list, err := executor.docker.ContainerList(ctx, client.ContainerListOptions{
		All: true, Filters: make(client.Filters).Add("volume", expected.DockerVolume),
	})
	if err != nil || len(list.Items) != 1 || list.Items[0].ID != dormant.ContainerID {
		return stateError(ctx, "MySQL adopted volume does not have exactly one dormant owner")
	}
	observed, err := executor.docker.ContainerInspect(ctx, dormant.ContainerID, client.ContainerInspectOptions{})
	if err != nil || !matchesDormantTransferContainer(observed.Container, request, expected, dormant) {
		return stateError(ctx, "MySQL dormant data has another runtime or active endpoint")
	}
	return nil
}

func matchesDormantTransferVolume(
	observed volume.Volume,
	expected StorageTransferEvidence,
	dormant DormantManagedStorage,
) bool {
	target, options, labels := expected.Intent.Target, observed.Options, observed.Labels
	return observed.Name == expected.DockerVolume && observed.Driver == "local" && observed.Scope == "local" &&
		len(options) == 3 && options["type"] == "none" && options["o"] == "bind" &&
		options["device"] == filepath.Join(target.AuthorizedVolumeDir, target.CandidateComposeKey) &&
		labels[managedLabel] == "true" && labels[typeLabel] == "volume" &&
		labels["com.groundplane.volume-id"] == target.CandidateVolumeID &&
		labels["com.groundplane.project-id"] == target.BackingServiceID &&
		labels["com.groundplane.environment-id"] == target.EnvironmentID && labels["com.groundplane.tenant-id"] == "" &&
		labels["com.docker.compose.project"] == dormant.ComposeProject &&
		labels["com.docker.compose.volume"] == target.CandidateComposeKey
}

func matchesDormantTransferContainer(observed container.InspectResponse, request Request,
	expected StorageTransferEvidence, dormant DormantManagedStorage,
) bool {
	target := expected.Intent.Target
	if observed.ID != dormant.ContainerID || observed.Image != request.ImageID ||
		observed.Config == nil || observed.Config.Image != dormant.ConfigImage ||
		observed.HostConfig == nil || observed.NetworkSettings == nil || observed.State == nil ||
		observed.State.Status != "created" || observed.State.Running || observed.State.Pid != 0 ||
		observed.State.Paused || observed.State.Restarting || observed.State.Dead || observed.State.OOMKilled ||
		observed.State.ExitCode != 0 || observed.State.Error != "" ||
		!dockerZeroTime(observed.State.StartedAt) || !dockerZeroTime(observed.State.FinishedAt) ||
		observed.RestartCount != 0 || observed.HostConfig.Privileged ||
		string(observed.HostConfig.NetworkMode) != dormant.ConsumerNetwork ||
		len(observed.HostConfig.PortBindings) != 0 || len(observed.Mounts) != 1 {
		return false
	}
	labels := observed.Config.Labels
	if labels[managedLabel] != "true" || labels[typeLabel] != "service" ||
		labels["com.groundplane.project-id"] != target.BackingServiceID || labels["com.groundplane.environment-id"] != target.EnvironmentID ||
		labels["com.groundplane.service-id"] != request.ServiceID || labels["com.groundplane.plan-id"] != dormant.PlanID ||
		labels["com.groundplane.render-generation"] != strconv.FormatUint(dormant.RenderGeneration, 10) ||
		labels["com.groundplane.tenant-id"] != "" || labels["com.docker.compose.project"] != dormant.ComposeProject ||
		labels["com.docker.compose.service"] != dormant.ComposeService || labels["com.docker.compose.config-hash"] != dormant.ComposeConfigHash {
		return false
	}
	mounted := observed.Mounts[0]
	if mounted.Type != mount.TypeVolume || mounted.Name != expected.DockerVolume || mounted.Destination != dataPath ||
		!mounted.RW {
		return false
	}
	network := observed.NetworkSettings
	if network.SandboxID != "" || network.SandboxKey != "" || len(network.Networks) > 1 {
		return false
	}
	for name, endpoint := range network.Networks {
		if name != dormant.ConsumerNetwork || endpoint == nil || endpoint.EndpointID != "" ||
			endpoint.NetworkID != "" && endpoint.NetworkID != dormant.ConsumerNetworkID ||
			endpoint.IPAddress.IsValid() || endpoint.GlobalIPv6Address.IsValid() {
			return false
		}
	}
	return true
}

func dockerZeroTime(value string) bool { return value == "0001-01-01T00:00:00Z" }
