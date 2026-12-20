package pginstancebackup

import (
	"context"
	"encoding/json"
	"slices"
	"strings"
	"time"

	"github.com/AlanD20/groundplane/pkg/errs"
)

const (
	capturePointLabel       = "com.groundplane.pg-instance-backup.point"
	captureTaskLabel        = "com.groundplane.backup-instance.task"
	captureSourceLabel      = "com.groundplane.pg-instance-backup.source"
	captureSourceStartLabel = "com.groundplane.pg-instance-backup.source-started-at"
)

// CaptureStart matches the durable instance launch checkpoint. Reusing the
// stage requires its original exact writer identity, not a Docker name lookup.
type CaptureStart struct {
	PointID                 string
	ToolContainerID         string
	DockerStagingVolumeName string
}

// LaunchRecorder returns success only after the supplied launch is durable.
type LaunchRecorder func(context.Context, CaptureStart) error

type CaptureState uint8

const (
	CaptureUnstarted CaptureState = iota + 1
	CaptureRunning
	CaptureSucceeded
	CaptureFailed
)

type captureWriterReport struct {
	state   CaptureState
	catalog captureCatalog
}

func captureTool(request CaptureRequest, baseline captureCatalog) toolboxRequest {
	return toolboxRequest{
		stage: request.Stage, phase: "capture", socket: request.Source.Socket.DockerName(),
		mount: toolboxMountStageWrite, tool: "sh",
		labels: []string{
			capturePointLabel + "=" + request.PointID,
			captureTaskLabel + "=" + request.Stage.TaskID,
			captureSourceLabel + "=" + request.Source.ContainerID,
			captureSourceStartLabel + "=" + request.Source.StartedAt.UTC().Format(time.RFC3339Nano),
		},
		arguments: []string{
			"-ec",
			writerScript,
			writerShellName,
			baseline.sourceLine,
			baseline.evidence.BackupToolVersion,
		},
	}
}

// Observe reports only the exact retained writer's state. Docker or identity
// ambiguity produces an error and does not change the stage or the writer.
func (executor *Executor) Observe(
	ctx context.Context,
	request CaptureRequest,
	start CaptureStart,
) (CaptureState, error) {
	report, err := executor.observeRetainedWriter(ctx, request, start)
	return report.state, err
}

func (executor *Executor) observeRetainedWriter(
	ctx context.Context,
	request CaptureRequest,
	start CaptureStart,
) (captureWriterReport, error) {
	if err := validateStart(request, start); err != nil {
		return captureWriterReport{}, err
	}
	if err := executor.observeStage(ctx, request.Stage); err != nil {
		return captureWriterReport{}, err
	}
	return executor.observeCaptureWriter(ctx, request, start.ToolContainerID)
}

// Resume waits for and verifies the recorded writer. A created-only writer
// remains unstarted on replay because Docker provides no compare-and-start
// operation that can distinguish a delayed prior start from an unused launch.
func (executor *Executor) Resume(
	ctx context.Context,
	request CaptureRequest,
	start CaptureStart,
) (CatalogEvidence, error) {
	if err := validateCaptureRequest(request); err != nil {
		return CatalogEvidence{}, err
	}
	ctx, cancel := context.WithTimeout(ctx, request.Timeout)
	defer cancel()
	return executor.finishCapture(ctx, request, start)
}

// Retire removes a previously authorized and reconciled writer by immutable ID.
// The caller owns classification of the attempt and settlement of the stage.
// Docker refuses this non-force removal if the writer is running or starts.
func (executor *Executor) Retire(ctx context.Context, request CaptureRequest, start CaptureStart) error {
	if err := validateStart(request, start); err != nil {
		return err
	}
	absent, err := executor.writerAbsent(ctx, start.ToolContainerID)
	if err != nil || absent {
		return err
	}
	if err := executor.observeStage(ctx, request.Stage); err != nil {
		return err
	}
	report, err := executor.observeCaptureWriter(ctx, request, start.ToolContainerID)
	if err != nil {
		return err
	}
	if report.state == CaptureRunning {
		return errs.New(errs.KindStateConflict, "postgres backup writer is still running")
	}
	return executor.removeWriter(ctx, start.ToolContainerID)
}

// RetireUnacknowledged closes an unrecorded create under an already fenced
// executor. The caller must prove there is no acknowledged launch for this
// attempt. Finding a running or previously started writer is ambiguous and
// cannot authorize removal on this path.
func (executor *Executor) RetireUnacknowledged(ctx context.Context, request CaptureRequest) error {
	if err := validateCaptureRequest(request); err != nil {
		return err
	}
	containerID, err := executor.findContainer(ctx, request.Stage.VolumeName()+"-capture")
	if err != nil {
		return err
	}
	if containerID == "" {
		return nil
	}
	if !validContainerID(containerID) || containerID == request.Source.ContainerID {
		return errs.New(errs.KindStateConflict, "unacknowledged postgres writer lookup is ambiguous")
	}
	if err := executor.observeStage(ctx, request.Stage); err != nil {
		return err
	}
	report, err := executor.observeCaptureWriter(ctx, request, containerID)
	if err != nil {
		return err
	}
	if report.state != CaptureUnstarted {
		return errs.New(errs.KindStateConflict, "unacknowledged postgres writer has already started")
	}
	return executor.removeWriter(ctx, containerID)
}

func (executor *Executor) findContainer(ctx context.Context, name string) (string, error) {
	value, err := executor.docker(ctx, inspectionTime, "inspect", "container", "ls", "--all", "--no-trunc",
		"--filter=name="+name, "--format", "{{.ID}}")
	if err != nil {
		return "", err
	}
	containerID := strings.TrimSpace(string(value))
	if containerID != "" && !validContainerID(containerID) {
		return "", errs.New(errs.KindStateConflict, "postgres instance container lookup is ambiguous")
	}
	return containerID, nil
}

func (executor *Executor) removeWriter(ctx context.Context, containerID string) error {
	_, removeErr := executor.docker(ctx, cleanupTime, "remove", "container", "rm", containerID)
	absent, proofErr := executor.writerAbsent(ctx, containerID)
	if proofErr == nil && absent {
		return nil
	}
	return errs.WrapJoined(errs.KindStateConflict,
		errs.New(errs.KindStateConflict, "postgres backup writer absence was not verified"), removeErr, proofErr)
}

func validateStart(request CaptureRequest, start CaptureStart) error {
	if err := validateCaptureRequest(request); err != nil {
		return err
	}
	if start.PointID != request.PointID || !validContainerID(start.ToolContainerID) ||
		start.ToolContainerID == request.Source.ContainerID || start.DockerStagingVolumeName != request.Stage.VolumeName() {
		return errs.New(errs.KindValidationFailed, "postgres backup launch does not bind the captured point and stage")
	}
	return nil
}

func (executor *Executor) writerAbsent(ctx context.Context, containerID string) (bool, error) {
	value, err := executor.docker(ctx, inspectionTime, "inspect", "container", "ls", "--all", "--no-trunc",
		"--filter=id="+containerID, "--format", "{{.ID}}")
	if err != nil {
		return false, err
	}
	switch strings.TrimSpace(string(value)) {
	case "":
		return true, nil
	case containerID:
		return false, nil
	default:
		return false, errs.New(errs.KindStateConflict, "postgres backup writer lookup returned a different runtime")
	}
}

func (executor *Executor) requireUnstartedWriter(
	ctx context.Context,
	request CaptureRequest,
	start CaptureStart,
	expected captureCatalog,
) error {
	if err := executor.requireCapturedSource(ctx, request.Source); err != nil {
		return err
	}
	report, err := executor.observeRetainedWriter(ctx, request, start)
	if err != nil {
		return err
	}
	if report.state != CaptureUnstarted || report.catalog != expected {
		return errs.New(errs.KindStateConflict, "postgres backup writer must remain unstarted until launch is recorded")
	}
	return nil
}

func (executor *Executor) finishCapture(
	ctx context.Context,
	request CaptureRequest,
	start CaptureStart,
) (CatalogEvidence, error) {
	report, err := executor.observeRetainedWriter(ctx, request, start)
	if err != nil {
		return CatalogEvidence{}, err
	}
	if report.state == CaptureRunning {
		if _, err := executor.docker(ctx, 0, "wait for", "container", "wait", start.ToolContainerID); err != nil {
			return CatalogEvidence{}, err
		}
		report, err = executor.observeRetainedWriter(ctx, request, start)
		if err != nil {
			return CatalogEvidence{}, err
		}
	}
	if report.state != CaptureSucceeded {
		return CatalogEvidence{}, errs.New(
			errs.KindStateConflict,
			"recorded postgres backup writer lacks a successful exit",
		)
	}
	if err := executor.verify(ctx, request.Stage); err != nil {
		return CatalogEvidence{}, err
	}
	evidence, err := executor.readCatalogReceipt(ctx, request.Stage)
	if err != nil {
		return CatalogEvidence{}, err
	}
	if evidence != report.catalog.evidence {
		return CatalogEvidence{}, errs.New(
			errs.KindStateConflict,
			"postgres instance catalog receipt differs from the recorded writer",
		)
	}
	return evidence, nil
}

type captureWriterInspection struct {
	ID      string    `json:"Id"`
	Name    string    `json:"Name"`
	Image   string    `json:"Image"`
	Created time.Time `json:"Created"`
	Config  struct {
		Image      string            `json:"Image"`
		Entrypoint []string          `json:"Entrypoint"`
		Command    []string          `json:"Cmd"`
		User       string            `json:"User"`
		Labels     map[string]string `json:"Labels"`
	} `json:"Config"`
	HostConfig struct {
		NetworkMode    string   `json:"NetworkMode"`
		PidMode        string   `json:"PidMode"`
		IpcMode        string   `json:"IpcMode"`
		ReadonlyRootfs bool     `json:"ReadonlyRootfs"`
		Privileged     bool     `json:"Privileged"`
		AutoRemove     bool     `json:"AutoRemove"`
		CapAdd         []string `json:"CapAdd"`
		CapDrop        []string `json:"CapDrop"`
		SecurityOpt    []string `json:"SecurityOpt"`
		RestartPolicy  struct {
			Name string `json:"Name"`
		} `json:"RestartPolicy"`
	} `json:"HostConfig"`
	Mounts []struct {
		Type        string `json:"Type"`
		Name        string `json:"Name"`
		Destination string `json:"Destination"`
		Writable    bool   `json:"RW"`
	} `json:"Mounts"`
	State toolCompletion `json:"State"`
}

func (executor *Executor) observeCaptureWriter(ctx context.Context, request CaptureRequest,
	containerID string,
) (captureWriterReport, error) {
	const format = `{"Id":{{json .Id}},"Name":{{json .Name}},"Image":{{json .Image}},` +
		`"Config":{"Image":{{json .Config.Image}},"Entrypoint":{{json .Config.Entrypoint}},"Cmd":{{json .Config.Cmd}},"User":{{json .Config.User}},"Labels":{{json .Config.Labels}}},` +
		`"HostConfig":{{json .HostConfig}},"Mounts":{{json .Mounts}},"State":{{json .State}}}`
	value, err := executor.docker(
		ctx,
		inspectionTime,
		"inspect",
		"container",
		"inspect",
		"--format",
		format,
		containerID,
	)
	if err != nil {
		return captureWriterReport{}, err
	}
	defer clear(value)
	var observed captureWriterInspection
	if json.Unmarshal(value, &observed) != nil || observed.ID != containerID || len(observed.Config.Command) != 5 {
		return captureWriterReport{}, errs.New(
			errs.KindStateConflict,
			"postgres backup writer differs from its captured runtime authority",
		)
	}
	baseline, err := parseCaptureCatalog(observed.Config.Command[3], observed.Config.Command[4])
	if err != nil || !executor.matchesCaptureWriter(request, baseline, observed) {
		return captureWriterReport{}, errs.New(
			errs.KindStateConflict,
			"postgres backup writer differs from its captured runtime authority",
		)
	}
	state := observed.State
	if state.Paused || state.Restarting || state.Dead {
		return captureWriterReport{}, errs.New(
			errs.KindStateConflict,
			"postgres backup writer has an indeterminate state",
		)
	}
	switch state.Status {
	case "created":
		if !state.Running && !state.OOMKilled && state.ExitCode == 0 && state.StartedAt.IsZero() &&
			state.FinishedAt.IsZero() {
			return captureWriterReport{state: CaptureUnstarted, catalog: baseline}, nil
		}
	case "running":
		if state.Running && !state.OOMKilled && !state.StartedAt.IsZero() && state.FinishedAt.IsZero() {
			return captureWriterReport{state: CaptureRunning, catalog: baseline}, nil
		}
	case "exited":
		if !state.Running && !state.StartedAt.IsZero() && !state.FinishedAt.Before(state.StartedAt) {
			if !state.OOMKilled && state.ExitCode == 0 {
				return captureWriterReport{state: CaptureSucceeded, catalog: baseline}, nil
			}
			return captureWriterReport{state: CaptureFailed, catalog: baseline}, nil
		}
	}
	return captureWriterReport{}, errs.New(errs.KindStateConflict, "postgres backup writer has an indeterminate state")
}

func (executor *Executor) matchesCaptureWriter(
	request CaptureRequest,
	catalog captureCatalog,
	observed captureWriterInspection,
) bool {
	tool := captureTool(request, catalog)
	configuration := observed.Config
	host := observed.HostConfig
	if observed.Name != "/"+tool.name() ||
		observed.Image != executor.tools.ImageID && observed.Image != executor.tools.ManifestDigest() ||
		configuration.Image != executor.tools.RepositoryDigest ||
		configuration.User != "70:70" ||
		!slices.Equal(configuration.Entrypoint, []string{tool.entrypoint()}) ||
		!slices.Equal(configuration.Command, tool.arguments) ||
		configuration.Labels[AttemptLabel] != request.Stage.AttemptID ||
		configuration.Labels[capturePointLabel] != request.PointID ||
		configuration.Labels[captureTaskLabel] != request.Stage.TaskID ||
		configuration.Labels[captureSourceLabel] != request.Source.ContainerID ||
		configuration.Labels[captureSourceStartLabel] != request.Source.StartedAt.UTC().Format(time.RFC3339Nano) ||
		host.NetworkMode != "none" ||
		!host.ReadonlyRootfs ||
		host.Privileged ||
		host.AutoRemove ||
		len(host.CapAdd) != 0 ||
		host.PidMode == "host" ||
		strings.HasPrefix(host.PidMode, "container:") ||
		host.IpcMode == "host" ||
		strings.HasPrefix(host.IpcMode, "container:") ||
		len(host.CapDrop) != 1 ||
		strings.TrimPrefix(host.CapDrop[0], "CAP_") != "ALL" ||
		len(host.SecurityOpt) != 1 ||
		(host.SecurityOpt[0] != "no-new-privileges" && host.SecurityOpt[0] != "no-new-privileges:true") ||
		(host.RestartPolicy.Name != "no" && host.RestartPolicy.Name != "") ||
		len(observed.Mounts) != 2 {
		return false
	}
	var socket, stage bool
	for _, mount := range observed.Mounts {
		if mount.Type != "volume" {
			return false
		}
		switch mount.Destination {
		case socketDirectory:
			socket = mount.Name == tool.socket && !mount.Writable
		case stageDirectory:
			stage = mount.Name == request.Stage.VolumeName() && mount.Writable
		default:
			return false
		}
	}
	return socket && stage
}
