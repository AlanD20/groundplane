package pginstancebackup

import (
	"context"
	"encoding/json"
	"strings"
	"time"

	"github.com/AlanD20/groundplane/internal/common/postgres16protocol"
	"github.com/AlanD20/groundplane/internal/common/runner"
	"github.com/AlanD20/groundplane/internal/infra/docker/instancestage"
	"github.com/AlanD20/groundplane/pkg/errs"
)

const localDockerSocket = "unix:///var/run/docker.sock"

type stageMount uint8

const (
	toolboxMountStageNone stageMount = iota
	toolboxMountStageRead
	toolboxMountStageWrite
)

type toolboxRequest struct {
	stage     Stage
	phase     string
	socket    string
	mount     stageMount
	tool      string
	arguments []string
	labels    []string
}

func (request toolboxRequest) name() string {
	return request.stage.VolumeName() + "-" + request.phase
}

func (request toolboxRequest) entrypoint() string {
	if request.tool == "sh" {
		return "/bin/sh"
	}
	return toolDirectory + "/" + request.tool
}

type containerInspection struct {
	ID     string            `json:"Id"`
	Image  string            `json:"Image"`
	Labels map[string]string `json:"Labels"`
	State  struct {
		Running    bool      `json:"Running"`
		Paused     bool      `json:"Paused"`
		Restarting bool      `json:"Restarting"`
		Dead       bool      `json:"Dead"`
		StartedAt  time.Time `json:"StartedAt"`
	} `json:"State"`
	Mounts []struct {
		Type        string `json:"Type"`
		Name        string `json:"Name"`
		Destination string `json:"Destination"`
		Writable    bool   `json:"RW"`
	} `json:"Mounts"`
}

type toolCompletion struct {
	Status     string    `json:"Status"`
	Running    bool      `json:"Running"`
	ExitCode   int       `json:"ExitCode"`
	OOMKilled  bool      `json:"OOMKilled"`
	Paused     bool      `json:"Paused"`
	Restarting bool      `json:"Restarting"`
	Dead       bool      `json:"Dead"`
	StartedAt  time.Time `json:"StartedAt"`
	FinishedAt time.Time `json:"FinishedAt"`
}

func (executor *Executor) observeSource(ctx context.Context, source Source) (time.Time, error) {
	observed, err := executor.readPostgresSourceContainer(ctx, source.ContainerID)
	if err != nil {
		return time.Time{}, err
	}
	return executor.verifyPostgresSourceContainer(ctx, source, observed)
}

func (executor *Executor) readPostgresSourceContainer(ctx context.Context, id string) (containerInspection, error) {
	// Exclude Config.Env, which contains database bootstrap credentials.
	const format = `{"Id":{{json .Id}},"Image":{{json .Image}},"Labels":{{json .Config.Labels}},"State":{{json .State}},"Mounts":{{json .Mounts}}}`
	output, err := executor.docker(ctx, inspectionTime, "inspect", "container", "inspect", "--format", format, id)
	if err != nil {
		return containerInspection{}, err
	}
	defer clear(output)
	var observed containerInspection
	if json.Unmarshal(output, &observed) != nil {
		return containerInspection{}, errs.New(errs.KindStateConflict, "postgres source runtime inspection is invalid")
	}
	return observed, nil
}

func (executor *Executor) verifyPostgresSourceContainer(
	ctx context.Context,
	source Source,
	observed containerInspection,
) (time.Time, error) {
	if observed.ID != source.ContainerID || observed.Image != source.ImageID || !observed.State.Running ||
		observed.State.Paused || observed.State.Restarting || observed.State.Dead || observed.State.StartedAt.IsZero() ||
		observed.Labels["com.groundplane.environment-id"] != source.Socket.EnvironmentID ||
		observed.Labels["com.groundplane.service-id"] != source.Socket.ServiceID ||
		observed.Labels["com.docker.compose.project"] != source.Socket.ProjectName() {
		return time.Time{}, errs.New(
			errs.KindStateConflict,
			"postgres source runtime no longer matches its backing service",
		)
	}
	socketName := source.Socket.DockerName()
	socketMounts, toolsMounts := 0, 0
	for _, mount := range observed.Mounts {
		if mount.Destination == socketDirectory {
			socketMounts++
			if mount.Type != "volume" || mount.Name != socketName || !mount.Writable {
				return time.Time{}, errs.New(
					errs.KindStateConflict,
					"postgres source socket volume differs from its runtime authority",
				)
			}
		}
		if mount.Destination == postgres16protocol.HelperDirectoryPath {
			toolsMounts++
			if mount.Type != "bind" || mount.Writable {
				return time.Time{}, errs.New(errs.KindStateConflict, "postgres source tools directory is not protected")
			}
		} else if strings.HasPrefix(mount.Destination, postgres16protocol.HelperDirectoryPath+"/") {
			return time.Time{}, errs.New(errs.KindStateConflict, "postgres source has a mount in its protected tools directory")
		}
	}
	if socketMounts != 1 || toolsMounts != 1 {
		return time.Time{}, errs.New(
			errs.KindStateConflict,
			"postgres source lacks a protected tools directory or dedicated local socket volume",
		)
	}
	volume, err := executor.observeVolume(ctx, socketName)
	if err != nil {
		return time.Time{}, err
	}
	if len(volume.Options) != 0 || !source.Socket.MatchesDockerLabels(volume.Labels) {
		return time.Time{}, errs.New(errs.KindStateConflict, "postgres source socket volume belongs to another runtime")
	}
	return observed.State.StartedAt, nil
}

func (executor *Executor) requireCapturedSource(ctx context.Context, source Source) error {
	startedAt, err := executor.observeSource(ctx, source)
	if err != nil {
		return err
	}
	if !startedAt.Equal(source.StartedAt) {
		return errs.New(errs.KindStateConflict, "postgres source runtime restarted after capture observation")
	}
	return nil
}

func (executor *Executor) observeStage(ctx context.Context, stage Stage) error {
	volume, err := executor.observeVolume(ctx, stage.VolumeName())
	if err != nil {
		return err
	}
	return executor.validateStageVolume(ctx, stage, volume)
}

func (executor *Executor) observeVolume(ctx context.Context, name string) (instancestage.Volume, error) {
	output, err := executor.docker(ctx, inspectionTime, "inspect", "volume", "inspect", name)
	if err != nil {
		return instancestage.Volume{}, err
	}
	var observations []instancestage.Volume
	if json.Unmarshal(output, &observations) != nil || len(observations) != 1 || observations[0].Name != name ||
		observations[0].Driver != "local" || observations[0].Scope != "local" {
		return instancestage.Volume{}, errs.New(
			errs.KindStateConflict,
			"postgres instance backup requires a local Docker volume",
		)
	}
	return observations[0], nil
}

// runTool executes one closed operation. The executable and arguments are
// provided only by the typed methods in this package. The read-only scratch
// image carries the native clients, with no network or other host mounts.
func (executor *Executor) runTool(ctx context.Context, stage Stage, phase, socket string, mode stageMount,
	tool string, arguments ...string,
) (output []byte, resultErr error) {
	if mode == toolboxMountStageWrite {
		return nil, errs.New(errs.KindStateConflict, "postgres backup cannot start an unrecorded stage writer")
	}
	containerID, err := executor.createTool(ctx, toolboxRequest{
		stage: stage, phase: phase, socket: socket, mount: mode, tool: tool, arguments: arguments,
	})
	if err != nil {
		return nil, err
	}
	defer func() {
		cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), cleanupTime)
		defer cancel()
		if _, err := executor.docker(cleanup, cleanupTime, "remove", "container", "rm", "--force", containerID); err != nil {
			output = nil
			resultErr = errs.WrapJoined(errs.KindStateConflict, resultErr, err)
		}
	}()
	output, err = executor.docker(ctx, 0, "execute", "container", "start", "--attach", containerID)
	if err != nil {
		return nil, err
	}
	if err := executor.requireSuccessfulExit(ctx, containerID); err != nil {
		return nil, err
	}
	return output, nil
}

func (executor *Executor) createTool(ctx context.Context, request toolboxRequest) (string, error) {
	create := []string{
		"container", "create", "--pull=never", "--restart=no", "--name=" + request.name(),
		"--label=" + AttemptLabel + "=" + request.stage.AttemptID,
		"--network=none", "--read-only", "--user=70:70", "--cap-drop=ALL", "--security-opt=no-new-privileges",
		"--pids-limit=64", "--log-driver=none", "--no-healthcheck", "--entrypoint=" + request.entrypoint(),
	}
	for _, label := range request.labels {
		create = append(create, "--label="+label)
	}
	if request.socket != "" {
		create = append(create, "--mount="+volumeMount(request.socket, socketDirectory, true))
	}
	if request.mount != toolboxMountStageNone {
		create = append(
			create,
			"--mount="+volumeMount(request.stage.VolumeName(), stageDirectory, request.mount == toolboxMountStageRead),
		)
	}
	create = append(create, executor.toolImage)
	create = append(create, request.arguments...)
	identity, err := executor.docker(ctx, inspectionTime, "create", create...)
	if err != nil {
		return "", err
	}
	containerID := strings.TrimSpace(string(identity))
	if !validContainerID(containerID) {
		return "", errs.New(errs.KindStateConflict, "postgres backup toolbox creation has uncertain ownership")
	}
	return containerID, nil
}

func (executor *Executor) requireSuccessfulExit(ctx context.Context, containerID string) error {
	state, err := executor.docker(
		ctx,
		inspectionTime,
		"inspect",
		"container",
		"inspect",
		"--format",
		"{{json .State}}",
		containerID,
	)
	if err != nil {
		return err
	}
	var observed toolCompletion
	if json.Unmarshal(state, &observed) != nil || observed.Status != "exited" || observed.Running ||
		observed.ExitCode != 0 || observed.OOMKilled || observed.StartedAt.IsZero() || observed.FinishedAt.Before(observed.StartedAt) {
		return errs.New(errs.KindStateConflict, "postgres backup toolbox did not report a successful exit")
	}
	return nil
}

func volumeMount(name, target string, readOnly bool) string {
	argument := "type=volume,source=" + name + ",target=" + target + ",volume-nocopy"
	if readOnly {
		argument += ",readonly"
	}
	return argument
}

func (executor *Executor) docker(
	ctx context.Context,
	timeout time.Duration,
	action string,
	arguments ...string,
) ([]byte, error) {
	result, err := executor.commands.Run(ctx, runner.RunCmdOpts{
		Name: "docker", Args: append([]string{"--host=" + localDockerSocket}, arguments...),
		Env: []string{
			"PATH=/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin",
			"LC_ALL=C",
		}, ReplaceEnv: true,
		Timeout: timeout, CaptureLimitBytes: maximumOutput,
	})
	if err != nil || result.ExitCode != 0 {
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		// Docker/tool diagnostics may contain cluster metadata. Do not forward
		// their bytes into the task's operator-visible diagnostic envelope.
		return nil, errs.New(
			errs.KindStateConflict,
			"postgres instance backup could not "+action+" its Docker resource",
		)
	}
	return result.Stdout, nil
}
