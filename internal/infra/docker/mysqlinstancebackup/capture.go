package mysqlinstancebackup

import (
	"context"
	"maps"
	"slices"
	"strings"
	"time"

	"github.com/AlanD20/groundplane/pkg/errs"
	containerderrdefs "github.com/containerd/errdefs"
	"github.com/moby/moby/api/types/container"
	"github.com/moby/moby/api/types/mount"
	"github.com/moby/moby/client"
)

type CaptureState uint8

const (
	CaptureUnstarted CaptureState = iota + 1
	CaptureRunning
	CaptureSucceeded
	CaptureFailed
)

// RetainedLaunch reconstructs the adapter binding from the sealed request and
// the helper ID in the durable capture checkpoint. Observe still attests the
// recorded digest against the immutable Docker helper.
func RetainedLaunch(request Request, helperID string) (Launch, error) {
	return retainedLaunch(request, helperID, Capture)
}

func retainedLaunch(request Request, helperID string, operation Operation) (Launch, error) {
	if request.Operation != operation || !validRequest(request) || !containerIDPattern.MatchString(helperID) ||
		helperID == request.Runtime.ContainerID {
		return Launch{}, errs.New(errs.KindValidationFailed, "MySQL instance backup launch identity is invalid")
	}
	request.ExcludedUsers = slices.Clone(request.ExcludedUsers)
	digest, err := requestDigest(request)
	if err != nil {
		return Launch{}, err
	}
	return Launch{HelperID: helperID, RequestSHA256: digest, Request: request}, nil
}

// Observe classifies only the immutable writer recorded for this capture and
// its private staging volume. It never falls back to a helper name.
func (executor *Executor) Observe(ctx context.Context, request Request, launch Launch) (CaptureState, error) {
	if err := validateCaptureLaunch(request, launch); err != nil {
		return 0, err
	}
	if err := executor.attestStage(ctx, request); err != nil {
		return 0, err
	}
	return executor.observeHelper(ctx, launch)
}

// Resume waits for an already running writer and reads the small tool receipt
// only after Docker independently proves a successful stopped execution.
// A retained created-only writer is never started by recovery.
func (executor *Executor) Resume(ctx context.Context, request Request, launch Launch) (CaptureEvidence, error) {
	state, err := executor.Observe(ctx, request, launch)
	if err != nil {
		return CaptureEvidence{}, err
	}
	if state == CaptureRunning {
		if _, bounded := ctx.Deadline(); !bounded {
			return CaptureEvidence{}, errs.New(
				errs.KindValidationFailed,
				"MySQL instance backup recovery requires a deadline",
			)
		}
		if err := executor.waitHelper(ctx, launch.HelperID); err != nil {
			return CaptureEvidence{}, err
		}
		state, err = executor.Observe(ctx, request, launch)
		if err != nil {
			return CaptureEvidence{}, err
		}
	}
	if state != CaptureSucceeded {
		return CaptureEvidence{}, operationError(ctx, "recorded MySQL instance backup writer lacks a successful exit")
	}
	if err := executor.attestRuntime(ctx, request); err != nil {
		return CaptureEvidence{}, err
	}
	return executor.readCaptureEvidence(ctx, request, launch.HelperID)
}

// Retire removes a previously reconciled helper by exact immutable ID using a
// non-force Docker removal. The Task owner retires the stage separately.
func (executor *Executor) Retire(ctx context.Context, request Request, launch Launch) error {
	if err := validateCaptureLaunch(request, launch); err != nil {
		return err
	}
	if executor.helperAbsent(ctx, launch.HelperID) {
		return nil
	}
	if err := executor.attestStage(ctx, request); err != nil {
		return err
	}
	state, err := executor.observeHelper(ctx, launch)
	if err != nil {
		if executor.helperAbsent(ctx, launch.HelperID) {
			return nil
		}
		return err
	}
	if state == CaptureRunning {
		return operationError(ctx, "MySQL instance backup writer is still running")
	}
	return executor.removeHelper(ctx, launch.HelperID)
}

// RetireUnacknowledged reconciles a helper that Docker may have created before
// its launch checkpoint became durable. The caller must prove that checkpoint
// absent and fence the former executor before using this path.
func (executor *Executor) RetireUnacknowledged(ctx context.Context, request Request) error {
	if request.Operation != Capture || !validRequest(request) {
		return errs.New(errs.KindValidationFailed, "MySQL instance backup capture authority is invalid")
	}
	result, err := executor.engine.ContainerInspect(ctx, helperName(request), client.ContainerInspectOptions{})
	if containerderrdefs.IsNotFound(err) {
		return nil
	}
	if err != nil {
		return operationError(ctx, "inspect unacknowledged MySQL instance backup helper")
	}
	launch, err := RetainedLaunch(request, result.Container.ID)
	if err != nil {
		return err
	}
	if !matchesHelper(result.Container, launch) {
		return operationError(ctx, "unacknowledged MySQL instance backup helper identity changed")
	}
	if err := executor.attestStage(ctx, request); err != nil {
		return err
	}
	state, err := executor.observeHelper(ctx, launch)
	if err != nil {
		return err
	}
	if state != CaptureUnstarted {
		return operationError(ctx, "unacknowledged MySQL instance backup writer already started")
	}
	return executor.removeHelper(ctx, launch.HelperID)
}

func (executor *Executor) removeHelper(ctx context.Context, id string) error {
	// An uncertain remove can have completed. Only an independent exact ID
	// read that reports absence can settle that outcome.
	_, _ = executor.engine.ContainerRemove(ctx, id, client.ContainerRemoveOptions{})
	if !executor.helperAbsent(ctx, id) {
		return operationError(ctx, "MySQL instance backup writer absence was not verified")
	}
	return nil
}

func validateCaptureLaunch(request Request, launch Launch) error {
	return validateRetainedLaunch(request, launch, Capture)
}

func validateRetainedLaunch(request Request, launch Launch, operation Operation) error {
	if request.Operation != operation || !validRequest(request) || !containerIDPattern.MatchString(launch.HelperID) ||
		launch.HelperID == request.Runtime.ContainerID {
		return errs.New(errs.KindValidationFailed, "MySQL instance backup launch identity is invalid")
	}
	requested, requestErr := requestDigest(request)
	recorded, launchErr := requestDigest(launch.Request)
	if requestErr != nil || launchErr != nil || requested != recorded || requested != launch.RequestSHA256 {
		return errs.New(errs.KindValidationFailed, "MySQL instance backup launch differs from the accepted request")
	}
	return nil
}

func (executor *Executor) helperAbsent(ctx context.Context, id string) bool {
	_, err := executor.engine.ContainerInspect(ctx, id, client.ContainerInspectOptions{})
	return containerderrdefs.IsNotFound(err)
}

func (executor *Executor) requireUnstarted(ctx context.Context, launch Launch) error {
	if err := executor.attestRuntime(ctx, launch.Request); err != nil {
		return err
	}
	// Docker can create a missing named volume on container creation. Check
	// its ownership again after the helper pins the mount.
	if err := executor.attestStage(ctx, launch.Request); err != nil {
		return err
	}
	state, err := executor.observeHelper(ctx, launch)
	if err != nil {
		return err
	}
	if state != CaptureUnstarted {
		return operationError(ctx, "MySQL instance backup helper is not unstarted")
	}
	return nil
}

func (executor *Executor) observeHelper(ctx context.Context, launch Launch) (CaptureState, error) {
	result, err := executor.engine.ContainerInspect(ctx, launch.HelperID, client.ContainerInspectOptions{})
	help := result.Container
	if err != nil || help.ID != launch.HelperID || !matchesHelper(help, launch) {
		return 0, operationError(ctx, "MySQL instance backup helper identity changed")
	}
	state := help.State
	if state == nil || state.Paused || state.Restarting || state.Dead {
		return 0, operationError(ctx, "MySQL instance backup helper has an indeterminate state")
	}
	started, startErr := time.Parse(time.RFC3339Nano, state.StartedAt)
	finished, finishErr := time.Parse(time.RFC3339Nano, state.FinishedAt)
	if startErr != nil || finishErr != nil {
		return 0, operationError(ctx, "MySQL instance backup helper timing evidence is invalid")
	}
	switch state.Status {
	case "created":
		if !state.Running && !state.OOMKilled && state.ExitCode == 0 && state.Error == "" && started.IsZero() &&
			finished.IsZero() {
			return CaptureUnstarted, nil
		}
	case "running":
		if state.Running && !state.OOMKilled && state.Error == "" && !started.IsZero() && finished.IsZero() {
			return CaptureRunning, nil
		}
	case "exited":
		if !state.Running && !started.IsZero() && !finished.Before(started) {
			if !state.OOMKilled && state.ExitCode == 0 && state.Error == "" {
				return CaptureSucceeded, nil
			}
			return CaptureFailed, nil
		}
	}
	return 0, operationError(ctx, "MySQL instance backup helper has an indeterminate state")
}

func matchesHelper(observed container.InspectResponse, launch Launch) bool {
	expected := helperOptions(launch.Request, launch.RequestSHA256)
	configuration, host := observed.Config, observed.HostConfig
	if configuration == nil || host == nil || observed.Name != "/"+expected.Name ||
		observed.Image != expected.Config.Image ||
		configuration.Image != expected.Config.Image ||
		configuration.WorkingDir != expected.Config.WorkingDir ||
		configuration.User != expected.Config.User ||
		configuration.Tty ||
		!configuration.OpenStdin ||
		!configuration.StdinOnce ||
		configuration.AttachStdout ||
		configuration.AttachStderr ||
		!slices.Equal(configuration.Entrypoint, expected.Config.Entrypoint) ||
		!slices.Equal(configuration.Cmd, expected.Config.Cmd) ||
		!hasHelperEnvironment(configuration.Env, expected.Config.Env) {
		return false
	}
	for key, value := range expected.Config.Labels {
		if configuration.Labels[key] != value {
			return false
		}
	}
	if host.NetworkMode != expected.HostConfig.NetworkMode || !host.ReadonlyRootfs || host.Privileged ||
		host.AutoRemove ||
		len(host.CapAdd) != 0 ||
		len(host.CapDrop) != 1 ||
		strings.TrimPrefix(host.CapDrop[0], "CAP_") != "ALL" ||
		len(host.SecurityOpt) != 1 ||
		(host.SecurityOpt[0] != "no-new-privileges" && host.SecurityOpt[0] != "no-new-privileges:true") ||
		(host.RestartPolicy.Name != "no" && host.RestartPolicy.Name != "") ||
		host.LogConfig.Type != "none" ||
		!maps.Equal(host.Tmpfs, expected.HostConfig.Tmpfs) ||
		host.PidMode == "host" ||
		strings.HasPrefix(string(host.PidMode), "container:") ||
		host.IpcMode == "host" ||
		strings.HasPrefix(string(host.IpcMode), "container:") {
		return false
	}
	return matchesStageMount(observed.Mounts, expected.HostConfig.Mounts[0])
}

func hasHelperEnvironment(observed, expected []string) bool {
	for _, value := range expected {
		key, _, _ := strings.Cut(value, "=")
		matches := 0
		for _, current := range observed {
			if strings.HasPrefix(current, key+"=") {
				if current != value {
					return false
				}
				matches++
			}
		}
		if matches != 1 {
			return false
		}
	}
	return true
}

func matchesStageMount(observed []container.MountPoint, expected mount.Mount) bool {
	stage, memory := false, false
	for _, actual := range observed {
		switch actual.Destination {
		case expected.Target:
			if stage || actual.Type != expected.Type || actual.Name != expected.Source ||
				actual.RW == expected.ReadOnly {
				return false
			}
			stage = true
		case "/run/gp-mysql":
			if memory || actual.Type != mount.TypeTmpfs || !actual.RW {
				return false
			}
			memory = true
		default:
			return false
		}
	}
	return stage
}
