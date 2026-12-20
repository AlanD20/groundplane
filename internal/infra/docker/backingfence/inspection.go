package backingfence

import (
	"context"
	"path"
	"strconv"
	"strings"
	"time"

	"github.com/AlanD20/groundplane/internal/common/environmentpath"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/containerd/errdefs"
	"github.com/moby/moby/api/types/container"
	"github.com/moby/moby/api/types/mount"
	"github.com/moby/moby/client"
)

// Inspect reconciles the captured target without attempting an effect. An
// authoritative Docker 404 only proves the full captured ID is absent. When
// no prior runtime was captured, the caller must establish absence separately.
func (executor *Executor) Inspect(ctx context.Context, target Target) (Observation, error) {
	if ctx == nil {
		return Observation{}, errs.New(errs.KindValidationFailed, "database fence requires an execution context")
	}
	volumeDir, err := validateTarget(executor.volumeRoot, target)
	if err != nil {
		return Observation{}, err
	}
	if err := ctx.Err(); err != nil {
		return Observation{}, err
	}
	result, err := executor.docker.ContainerInspect(ctx, target.ContainerID, client.ContainerInspectOptions{})
	if canceled := ctx.Err(); canceled != nil {
		return Observation{}, canceled
	}
	if errdefs.IsNotFound(err) {
		return Observation{ContainerID: target.ContainerID, Status: Absent}, nil
	}
	if err != nil {
		return Observation{}, errs.Wrap(errs.KindRequestFailed, err)
	}
	inspect := result.Container
	if inspect.ID != target.ContainerID || inspect.Image != target.ImageID || inspect.Config == nil ||
		inspect.HostConfig == nil || inspect.State == nil || !sameRuntimeLabels(inspect.Config.Labels, target) {
		return Observation{}, errs.New(errs.KindStateConflict, "database predecessor identity or ownership changed")
	}
	observation, err := inspectState(target, inspect.State, inspect.HostConfig.RestartPolicy)
	if err != nil {
		return Observation{}, err
	}
	if err := executor.inspectVolume(ctx, target, volumeDir, inspect.Mounts); err != nil {
		return Observation{}, err
	}
	return observation, nil
}

func validateTarget(root string, target Target) (string, error) {
	if err := target.Validate(); err != nil {
		return "", err
	}
	return environmentpath.Derive(root, environmentpath.Scope{
		ProjectKind: environmentpath.ProjectKindBacking, ProjectID: target.ProjectID, EnvironmentID: target.EnvironmentID,
	})
}

func sameRuntimeLabels(labels map[string]string, target Target) bool {
	return sameOwnerLabels(labels, target, "service") && labels["com.groundplane.service-id"] == target.ServiceID &&
		labels["com.groundplane.plan-id"] == target.AppliedPlanID &&
		labels["com.groundplane.render-generation"] == strconv.FormatUint(target.RenderGeneration, 10) &&
		labels["com.groundplane.component-id"] == "" && labels["com.docker.compose.service"] == target.ComposeName
}

func sameOwnerLabels(labels map[string]string, target Target, kind string) bool {
	return labels["com.groundplane.managed"] == "true" && labels["com.groundplane.kind"] == kind &&
		labels["com.groundplane.project-id"] == target.ProjectID && labels["com.groundplane.environment-id"] == target.EnvironmentID &&
		labels["com.groundplane.tenant-id"] == "" && labels["com.docker.compose.project"] == "gp-"+strings.ToLower(target.EnvironmentID)
}

func inspectState(target Target, state *container.State, restart container.RestartPolicy) (Observation, error) {
	started, err := time.Parse(time.RFC3339Nano, state.StartedAt)
	if err != nil || !started.Equal(target.StartedAt) || state.Paused || state.Restarting || state.Dead {
		return Observation{}, errs.New(errs.KindStateConflict, "database predecessor start or lifecycle state changed")
	}
	// An empty legacy policy name may be Docker's default. Require an explicit
	// disabled readback before reporting a retained container restart-safe.
	disabled := restart.Name == container.RestartPolicyDisabled && restart.MaximumRetryCount == 0
	if !disabled && restart != dockerRestartPolicy(target.RestartPolicy) {
		return Observation{}, errs.New(errs.KindStateConflict, "database predecessor restart policy changed")
	}
	observation := Observation{ContainerID: target.ContainerID, StartedAt: started, RestartDisabled: disabled}
	switch {
	case state.Status == container.StateRunning && state.Running && state.Pid > 0:
		observation.Status = Running
	case state.Status == container.StateExited && !state.Running && state.Pid == 0:
		finished, err := time.Parse(time.RFC3339Nano, state.FinishedAt)
		if err != nil || finished.Before(started) {
			return Observation{}, errs.New(
				errs.KindStateConflict,
				"database predecessor exit has no valid finish timestamp",
			)
		}
		observation.Status, observation.FinishedAt, observation.ExitCode = Exited, finished, state.ExitCode
	default:
		return Observation{}, errs.New(
			errs.KindStateConflict,
			"database predecessor is not in an inspectable running or exited state",
		)
	}
	return observation, nil
}

func (executor *Executor) inspectVolume(
	ctx context.Context,
	target Target,
	volumeDir string,
	mounts []container.MountPoint,
) error {
	volumeName := "gp_vol_" + strings.ToLower(target.DataVolumeID)
	destination := target.Engine.DataPath()
	var selected *container.MountPoint
	for index := range mounts {
		item := &mounts[index]
		clean := path.Clean(item.Destination)
		if clean != destination {
			if clean == "/" || strings.HasPrefix(clean, destination+"/") || strings.HasPrefix(destination, clean+"/") ||
				item.Name == volumeName {
				return errs.New(
					errs.KindStateConflict,
					"database predecessor data mount is shadowed or mounted more than once",
				)
			}
			continue
		}
		if selected != nil || item.Destination != destination || item.Type != mount.TypeVolume ||
			item.Name != volumeName || item.Driver != "local" || !item.RW ||
			!path.IsAbs(item.Source) || item.Source != path.Clean(item.Source) {
			return errs.New(errs.KindStateConflict, "database predecessor data mount changed")
		}
		selected = item
	}
	if selected == nil {
		return errs.New(errs.KindStateConflict, "database predecessor data mount is missing")
	}
	result, err := executor.docker.VolumeInspect(ctx, volumeName, client.VolumeInspectOptions{})
	if canceled := ctx.Err(); canceled != nil {
		return canceled
	}
	if err != nil {
		return errs.Wrap(errs.KindRequestFailed, err)
	}
	volume := result.Volume
	if volume.Name != volumeName || volume.Driver != "local" || volume.Scope != "local" ||
		volume.Mountpoint != selected.Source || !sameOwnerLabels(volume.Labels, target, "volume") ||
		volume.Labels["com.docker.compose.volume"] != target.DataVolumeKey || len(volume.Options) != 3 ||
		volume.Options["type"] != "none" || volume.Options["o"] != "bind" ||
		volume.Options["device"] != path.Join(volumeDir, target.DataVolumeKey) {
		return errs.New(errs.KindStateConflict, "database predecessor data volume ownership or storage path changed")
	}
	return nil
}

func dockerRestartPolicy(policy RestartPolicy) container.RestartPolicy {
	return container.RestartPolicy{
		Name:              container.RestartPolicyMode(policy.Name),
		MaximumRetryCount: policy.MaximumRetryCount,
	}
}

func lowerHexID(value string) bool {
	if len(value) != 64 {
		return false
	}
	for index := range len(value) {
		char := value[index]
		if !(char >= '0' && char <= '9' || char >= 'a' && char <= 'f') {
			return false
		}
	}
	return true
}

func validComposeKey(value string) bool {
	if value == "" || value == "." || value == ".." || len(value) > 255 {
		return false
	}
	for index := range len(value) {
		char := value[index]
		if !(char >= '0' && char <= '9' || char >= 'a' && char <= 'z' || char >= 'A' && char <= 'Z' ||
			char == '-' || char == '_' || char == '.') {
			return false
		}
	}
	return true
}
