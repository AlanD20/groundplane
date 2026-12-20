package mysqlrestorecandidate

import (
	"context"
	"maps"
	"slices"
	"strings"
	"time"

	"github.com/AlanD20/groundplane/internal/infra/docker/mysqlinstancebackup"
	containerderrdefs "github.com/containerd/errdefs"
	"github.com/moby/moby/api/types/container"
	"github.com/moby/moby/api/types/mount"
	"github.com/moby/moby/api/types/volume"
	"github.com/moby/moby/client"
)

const (
	dataPath       = "/var/lib/mysql"
	runtimePath    = "/run/gp-mysql-candidate"
	candidateType  = "mysql-instance-restore-candidate"
	managedLabel   = "com.groundplane.managed"
	typeLabel      = "com.groundplane.kind"
	attemptLabel   = "com.groundplane.mysql-restore.attempt"
	pointLabel     = "com.groundplane.mysql-restore.point"
	authorityLabel = "com.groundplane.mysql-restore.request-sha256"
)

type engine interface {
	ImageInspect(context.Context, string, ...client.ImageInspectOption) (client.ImageInspectResult, error)
	NetworkCreate(context.Context, string, client.NetworkCreateOptions) (client.NetworkCreateResult, error)
	NetworkInspect(context.Context, string, client.NetworkInspectOptions) (client.NetworkInspectResult, error)
	VolumeCreate(context.Context, client.VolumeCreateOptions) (client.VolumeCreateResult, error)
	VolumeInspect(context.Context, string, client.VolumeInspectOptions) (client.VolumeInspectResult, error)
	ContainerCreate(context.Context, client.ContainerCreateOptions) (client.ContainerCreateResult, error)
	ContainerAttach(context.Context, string, client.ContainerAttachOptions) (client.ContainerAttachResult, error)
	ContainerStart(context.Context, string, client.ContainerStartOptions) (client.ContainerStartResult, error)
	ContainerInspect(context.Context, string, client.ContainerInspectOptions) (client.ContainerInspectResult, error)
	ContainerList(context.Context, client.ContainerListOptions) (client.ContainerListResult, error)
	CopyFromContainer(context.Context, string, client.CopyFromContainerOptions) (client.CopyFromContainerResult, error)
	Close() error
}

type observedCandidate struct {
	created, running      bool
	startedAt, finishedAt time.Time
	volumeMountpoint      string
}

func candidateName(request Request) string {
	return "gp-mysql-green-" + strings.ToLower(request.AttemptID)
}
func dataVolume(request Request) string { return candidateName(request) + "-data" }
func privateNetwork(request Request) string {
	return candidateName(request) + "-private"
}

func candidatesLabels(request Request, digest, kind string) map[string]string {
	return map[string]string{
		managedLabel: "true", typeLabel: kind, attemptLabel: request.AttemptID, pointLabel: request.PointID, authorityLabel: digest,
		"com.groundplane.service-id": request.ServiceID, mysqlinstancebackup.RestoreCandidateLabel: request.TaskID,
	}
}

func (executor *Executor) create(ctx context.Context, request Request) (Launch, error) {
	digest, err := requestDigest(request)
	if err != nil {
		return Launch{}, err
	}
	image, err := executor.docker.ImageInspect(ctx, request.ImageReference)
	if err != nil || image.ID != request.ImageID || image.Os != "linux" ||
		(image.Architecture != "amd64" && image.Architecture != "arm64") {
		return Launch{}, stateError(ctx, "pinned MySQL restore candidate image is unavailable")
	}
	if _, err := executor.docker.ContainerInspect(ctx, candidateName(request), client.ContainerInspectOptions{}); !containerderrdefs.IsNotFound(
		err,
	) {
		return Launch{}, stateError(ctx, "MySQL restore candidate name is not proven unused")
	}
	if _, err := executor.docker.VolumeInspect(ctx, dataVolume(request), client.VolumeInspectOptions{}); !containerderrdefs.IsNotFound(
		err,
	) {
		return Launch{}, stateError(ctx, "MySQL restore candidate data volume is not proven unused")
	}
	if _, err := executor.docker.NetworkInspect(ctx, privateNetwork(request), client.NetworkInspectOptions{}); !containerderrdefs.IsNotFound(
		err,
	) {
		return Launch{}, stateError(ctx, "MySQL restore candidate network is not proven unused")
	}
	launch := Launch{DataVolume: dataVolume(request), RequestSHA256: digest}
	data, err := executor.docker.VolumeCreate(ctx, client.VolumeCreateOptions{
		Name: launch.DataVolume, Driver: "local", Labels: candidatesLabels(request, digest, candidateType+"-data"),
	})
	if err != nil || !matchesVolume(request, launch, data.Volume) {
		return launch, stateError(ctx, "create fresh MySQL restore candidate data volume")
	}
	net, err := executor.docker.NetworkCreate(ctx, privateNetwork(request), client.NetworkCreateOptions{
		Driver: "bridge", Scope: "local", Internal: true, Labels: candidatesLabels(request, digest, candidateType+"-network"),
	})
	if err != nil || !dockerID.MatchString(net.ID) {
		return launch, stateError(ctx, "create private MySQL restore candidate network")
	}
	launch.NetworkID = net.ID
	created, err := executor.docker.ContainerCreate(ctx, candidateOptions(request, launch))
	if err != nil || !dockerID.MatchString(created.ID) {
		return launch, stateError(ctx, "create isolated MySQL restore candidate")
	}
	launch.ContainerID = created.ID
	return launch, nil
}

func (executor *Executor) requireUnstarted(ctx context.Context, request Request, launch Launch) error {
	if err := validateLaunch(request, launch); err != nil {
		return err
	}
	state, err := executor.observe(ctx, request, launch)
	if err != nil {
		return err
	}
	if !state.created {
		return stateError(ctx, "MySQL restore candidate is not confirmed unstarted")
	}
	return nil
}

func (executor *Executor) bootstrap(ctx context.Context, launch Launch, password []byte) error {
	attached, err := executor.docker.ContainerAttach(
		ctx,
		launch.ContainerID,
		client.ContainerAttachOptions{Stream: true, Stdin: true},
	)
	if err != nil || attached.Conn == nil {
		return stateError(ctx, "attach MySQL restore candidate bootstrap channel")
	}
	stopCancellation := context.AfterFunc(ctx, attached.Close)
	defer stopCancellation()
	defer attached.Close()
	if _, err := executor.docker.ContainerStart(ctx, launch.ContainerID, client.ContainerStartOptions{}); err != nil {
		return stateError(ctx, "start isolated MySQL restore candidate")
	}
	input := append(append([]byte(nil), password...), '\n')
	defer clear(input)
	written, err := attached.Conn.Write(input)
	if err != nil || written != len(input) {
		return stateError(ctx, "deliver MySQL restore candidate bootstrap credential")
	}
	if err := attached.CloseWrite(); err != nil {
		return stateError(ctx, "close MySQL restore candidate bootstrap channel")
	}
	return nil
}

func (executor *Executor) observe(ctx context.Context, request Request, launch Launch) (observedCandidate, error) {
	result, err := executor.docker.ContainerInspect(ctx, launch.ContainerID, client.ContainerInspectOptions{})
	observed := result.Container
	if err != nil || observed.ID != launch.ContainerID || !matchesCandidate(observed, request, launch) {
		return observedCandidate{}, stateError(ctx, "MySQL restore candidate runtime identity changed")
	}
	state := observed.State
	started, startErr := time.Parse(time.RFC3339Nano, state.StartedAt)
	finished, finishErr := time.Parse(time.RFC3339Nano, state.FinishedAt)
	if startErr != nil || finishErr != nil || state.Paused || state.Restarting || state.Dead || state.OOMKilled ||
		state.Error != "" {
		return observedCandidate{}, stateError(ctx, "MySQL restore candidate execution state is unsafe")
	}
	created := state.Status == "created" && !state.Running && started.IsZero() && finished.IsZero() &&
		state.ExitCode == 0
	running := state.Status == "running" && state.Running && !started.IsZero() && finished.IsZero()
	stopped := state.Status == "exited" && !state.Running && !started.IsZero() && finished.After(started) &&
		state.ExitCode == 0
	if !created && !running && !stopped {
		return observedCandidate{}, stateError(ctx, "MySQL restore candidate container state is unverified")
	}
	if err := executor.observeIsolation(ctx, request, launch, observed, running); err != nil {
		return observedCandidate{}, err
	}
	resultState := observedCandidate{created: created, running: running, startedAt: started, finishedAt: finished}
	for _, mount := range observed.Mounts {
		if mount.Destination == dataPath {
			resultState.volumeMountpoint = mount.Source
		}
	}
	return resultState, nil
}

func (executor *Executor) observeIsolation(ctx context.Context, request Request, launch Launch,
	observed container.InspectResponse, running bool,
) error {
	data, err := executor.docker.VolumeInspect(ctx, launch.DataVolume, client.VolumeInspectOptions{})
	if err != nil || !matchesVolume(request, launch, data.Volume) {
		return stateError(ctx, "MySQL restore candidate data volume ownership changed")
	}
	net, err := executor.docker.NetworkInspect(ctx, launch.NetworkID, client.NetworkInspectOptions{})
	private := net.Network
	if err != nil || private.ID != launch.NetworkID || private.Name != privateNetwork(request) || !private.Internal ||
		private.Driver != "bridge" || private.Scope != "local" || private.Ingress || private.Attachable ||
		!hasLabels(private.Labels, candidatesLabels(request, launch.RequestSHA256, candidateType+"-network")) {
		return stateError(ctx, "MySQL restore candidate network isolation changed")
	}
	if running {
		_, joined := private.Containers[launch.ContainerID]
		if !joined || len(private.Containers) != 1 || observed.NetworkSettings == nil ||
			len(observed.NetworkSettings.Networks) != 1 {
			return stateError(ctx, "MySQL restore candidate network admits another endpoint")
		}
		for _, endpoint := range observed.NetworkSettings.Networks {
			if endpoint == nil || endpoint.NetworkID != launch.NetworkID {
				return stateError(ctx, "MySQL restore candidate attached to an unexpected network")
			}
		}
	} else if len(private.Containers) != 0 {
		return stateError(ctx, "prepared MySQL restore candidate network is not empty")
	}
	return nil
}

func matchesVolume(request Request, launch Launch, data volume.Volume) bool {
	return data.Name == launch.DataVolume && data.Driver == "local" && data.Scope == "local" &&
		len(data.Options) == 0 &&
		hasLabels(data.Labels, candidatesLabels(request, launch.RequestSHA256, candidateType+"-data"))
}

func matchesCandidate(observed container.InspectResponse, request Request, launch Launch) bool {
	expected := candidateOptions(request, launch)
	configuration, host := observed.Config, observed.HostConfig
	if observed.Name != "/"+expected.Name || observed.Image != request.ImageID || observed.State == nil ||
		configuration == nil ||
		host == nil ||
		configuration.Image != request.ImageID ||
		configuration.User != "0:0" ||
		configuration.Tty ||
		!configuration.OpenStdin ||
		!configuration.StdinOnce ||
		configuration.AttachStdout ||
		configuration.AttachStderr ||
		configuration.Healthcheck == nil ||
		!slices.Equal(configuration.Healthcheck.Test, expected.Config.Healthcheck.Test) ||
		!slices.Equal(configuration.Entrypoint, expected.Config.Entrypoint) ||
		!slices.Equal(configuration.Cmd, expected.Config.Cmd) ||
		!hasLabels(configuration.Labels, expected.Config.Labels) ||
		host.NetworkMode != expected.HostConfig.NetworkMode ||
		host.Privileged ||
		host.AutoRemove ||
		host.PublishAllPorts ||
		len(host.PortBindings) != 0 ||
		!host.ReadonlyRootfs ||
		(host.RestartPolicy.Name != "no" && host.RestartPolicy.Name != "") ||
		host.LogConfig.Type != "none" ||
		!maps.Equal(host.Tmpfs, expected.HostConfig.Tmpfs) ||
		!sameCapabilities(host.CapAdd, expected.HostConfig.CapAdd) ||
		!sameCapabilities(host.CapDrop, expected.HostConfig.CapDrop) ||
		len(host.SecurityOpt) != 1 ||
		(host.SecurityOpt[0] != "no-new-privileges" && host.SecurityOpt[0] != "no-new-privileges:true") ||
		host.PidMode == "host" ||
		strings.HasPrefix(string(host.PidMode), "container:") ||
		host.IpcMode == "host" ||
		strings.HasPrefix(string(host.IpcMode), "container:") {
		return false
	}
	return matchesMounts(observed.Mounts, launch.DataVolume, expected.HostConfig.Tmpfs)
}

func hasLabels(actual, expected map[string]string) bool {
	for key, value := range expected {
		if actual[key] != value {
			return false
		}
	}
	return true
}

func sameCapabilities(actual, expected []string) bool {
	if len(actual) != len(expected) {
		return false
	}
	for _, value := range expected {
		if !slices.ContainsFunc(
			actual,
			func(capability string) bool { return strings.TrimPrefix(capability, "CAP_") == value },
		) {
			return false
		}
	}
	return true
}

func matchesMounts(observed []container.MountPoint, data string, tmpfs map[string]string) bool {
	seen := make(map[string]bool, len(observed))
	for _, found := range observed {
		if seen[found.Destination] || !found.RW {
			return false
		}
		seen[found.Destination] = true
		if found.Destination == dataPath {
			if found.Type != mount.TypeVolume || found.Name != data {
				return false
			}
		} else if _, authorized := tmpfs[found.Destination]; !authorized || found.Type != mount.TypeTmpfs {
			return false
		}
	}
	return seen[dataPath]
}
