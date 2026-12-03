// Package operatorhostexec runs a restricted command on the selected host's
// local Docker Engine. Host operations and secret grants use separate brokers.
package operatorhostexec

import (
	"bytes"
	"context"
	"errors"
	"io"
	"runtime"
	"strings"
	"time"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/imageref"
	"github.com/AlanD20/groundplane/internal/common/operatorhostpolicy"
	"github.com/AlanD20/groundplane/pkg/errs"
	containerderrdefs "github.com/containerd/errdefs"
	"github.com/moby/moby/api/pkg/stdcopy"
	"github.com/moby/moby/api/types/container"
	"github.com/moby/moby/client"
	digest "github.com/opencontainers/go-digest"
)

const (
	MaximumOutputBytes = 4096
	ShellImage         = "docker.io/library/busybox@sha256:a7dbc319b1438115a207e11930dc4bb3e643dcb3ec0bdd694bb36cd8fad289ec"
	executionLimit     = 20 * time.Second
	cleanupLimit       = 10 * time.Second
	managedLabel       = "com.groundplane.managed"
	kindLabel          = "com.groundplane.kind"
	operatorKind       = "operator-host-command"
	processIdentity    = "65532:65532"
)

type Engine interface {
	ImageInspect(context.Context, string, ...client.ImageInspectOption) (client.ImageInspectResult, error)
	ContainerCreate(context.Context, client.ContainerCreateOptions) (client.ContainerCreateResult, error)
	ContainerInspect(context.Context, string, client.ContainerInspectOptions) (client.ContainerInspectResult, error)
	ContainerAttach(context.Context, string, client.ContainerAttachOptions) (client.ContainerAttachResult, error)
	ContainerStart(context.Context, string, client.ContainerStartOptions) (client.ContainerStartResult, error)
	ContainerWait(context.Context, string, client.ContainerWaitOptions) client.ContainerWaitResult
	ContainerRemove(context.Context, string, client.ContainerRemoveOptions) (client.ContainerRemoveResult, error)
}

type Result struct {
	Stdout    string `json:"stdout"`
	Stderr    string `json:"stderr"`
	ExitCode  int64  `json:"exit_code"`
	Truncated bool   `json:"truncated,omitempty"`
}

type Executor struct {
	engine Engine
	image  string
	slots  chan struct{}
	close  func() error
}

// OpenLocal opens the local daemon without inheriting Docker client settings
// or registry credentials from the environment.
func OpenLocal() (*Executor, error) {
	engine, err := client.New(client.WithHost("unix:///var/run/docker.sock"))
	if err != nil {
		return nil, errs.Wrap(errs.KindInternal, err)
	}
	executor, err := New(engine, ShellImage)
	if err != nil {
		return nil, errors.Join(err, engine.Close())
	}
	executor.close = engine.Close
	return executor, nil
}

func (executor *Executor) Close() error {
	if executor == nil || executor.close == nil {
		return nil
	}
	return executor.close()
}

// New takes the installation's trusted, preloaded shell image. Model input
// cannot select an image, environment, filesystem, network or process identity.
func New(engine Engine, image string) (*Executor, error) {
	if engine == nil || !imageref.IsDigestPinned(image) {
		return nil, errs.New(errs.KindValidationFailed, "restricted host executor requires a pinned shell image")
	}
	return &Executor{engine: engine, image: image, slots: make(chan struct{}, 2)}, nil
}

func (executor *Executor) Run(ctx context.Context, command operatorhostpolicy.Command) (result Result, runErr error) {
	if err := command.Validate(); err != nil {
		return Result{}, err
	}
	select {
	case executor.slots <- struct{}{}:
		defer func() { <-executor.slots }()
	default:
		return Result{}, errs.New(
			errs.KindStateConflict,
			"this host is already running its maximum number of chat commands",
		)
	}
	ctx, cancel := context.WithTimeout(ctx, executionLimit)
	defer cancel()
	image, err := executor.shellImage(ctx)
	if err != nil {
		return Result{}, err
	}
	name := "gp-operator-command-" + strings.ToLower(ids.NewULID())
	options := createOptions(name, image, command)
	created, err := executor.engine.ContainerCreate(ctx, options)
	defer func() {
		runErr = errors.Join(runErr, executor.cleanup(ctx, name, created.ID))
	}()
	if err != nil || !isContainerID(created.ID) {
		return Result{}, unavailable()
	}
	observed, err := executor.engine.ContainerInspect(ctx, created.ID, client.ContainerInspectOptions{})
	if err != nil || !matchesBoundary(observed, options) {
		return Result{}, errs.New(errs.KindStateConflict, "restricted host command isolation could not be verified")
	}
	return executor.run(ctx, created.ID)
}

func (executor *Executor) shellImage(ctx context.Context) (string, error) {
	image, err := executor.engine.ImageInspect(ctx, executor.image)
	if err != nil || image.Config == nil || image.Os != "linux" || image.Architecture != runtime.GOARCH {
		return "", errs.New(errs.KindStateConflict, "restricted host command image is unavailable")
	}
	id, err := digest.Parse(image.ID)
	if err != nil || id.Algorithm() != digest.SHA256 || len(image.Config.Volumes) != 0 {
		return "", errs.New(errs.KindStateConflict, "restricted host command image has incompatible defaults")
	}
	for _, entry := range image.Config.Env {
		// Docker supplies the image environment before applying explicit
		// container overrides. The only inherited key may be PATH, which
		// createOptions replaces.
		key, _, _ := strings.Cut(entry, "=")
		if key != "PATH" {
			return "", errs.New(errs.KindStateConflict, "restricted host command image has incompatible defaults")
		}
	}
	return image.ID, nil
}

func (executor *Executor) run(ctx context.Context, id string) (Result, error) {
	attach, err := executor.engine.ContainerAttach(ctx, id, client.ContainerAttachOptions{
		Stream: true, Stdout: true, Stderr: true,
	})
	if err != nil || attach.Conn == nil || attach.Reader == nil {
		return Result{}, unavailable()
	}
	defer attach.Close()
	readDone := make(chan error, 1)
	stdout, stderr := &limitedOutput{}, &limitedOutput{}
	go func() {
		_, err := stdcopy.StdCopy(stdout, stderr, attach.Reader)
		readDone <- err
	}()
	defer func() {
		attach.Close()
		if readDone != nil {
			<-readDone
		}
	}()
	wait := executor.engine.ContainerWait(
		ctx,
		id,
		client.ContainerWaitOptions{Condition: container.WaitConditionNextExit},
	)
	if wait.Result == nil || wait.Error == nil {
		return Result{}, unavailable()
	}
	if _, err := executor.engine.ContainerStart(ctx, id, client.ContainerStartOptions{}); err != nil {
		return Result{}, unavailable()
	}
	var result Result
	select {
	case status, ok := <-wait.Result:
		if !ok || status.Error != nil {
			return Result{}, unavailable()
		}
		result.ExitCode = status.StatusCode
	case <-wait.Error:
		return Result{}, unavailable()
	case <-ctx.Done():
		return Result{}, ctx.Err()
	}
	select {
	case err := <-readDone:
		readDone = nil
		if err != nil && !errors.Is(err, io.EOF) {
			return Result{}, unavailable()
		}
		result.Stdout, result.Stderr = stdout.String(), stderr.String()
		result.Truncated = stdout.truncated || stderr.truncated
		return result, nil
	case <-ctx.Done():
		return Result{}, ctx.Err()
	}
}

func (executor *Executor) cleanup(ctx context.Context, name, capturedID string) error {
	ctx, stop := context.WithTimeout(context.WithoutCancel(ctx), cleanupLimit)
	defer stop()
	observed, err := executor.engine.ContainerInspect(ctx, name, client.ContainerInspectOptions{})
	if containerderrdefs.IsNotFound(err) {
		return nil
	}
	if err != nil || !isContainerID(observed.Container.ID) || observed.Container.Config == nil ||
		(capturedID != "" && capturedID != observed.Container.ID) ||
		observed.Container.Config.Labels[managedLabel] != "true" ||
		observed.Container.Config.Labels[kindLabel] != operatorKind ||
		observed.Container.Name != "/"+name {
		return errs.New(errs.KindStateConflict, "restricted host command cleanup could not verify execution ownership")
	}
	if _, err := executor.engine.ContainerRemove(ctx, observed.Container.ID, client.ContainerRemoveOptions{
		Force: true,
	}); err != nil && !containerderrdefs.IsNotFound(err) {
		return errs.New(errs.KindStorageUnavailable, "restricted host command cleanup is incomplete")
	}
	return nil
}

func isContainerID(value string) bool {
	if len(value) != 64 {
		return false
	}
	for _, char := range value {
		if !strings.ContainsRune("0123456789abcdef", char) {
			return false
		}
	}
	return true
}

func unavailable() error {
	return errs.New(errs.KindStorageUnavailable, "restricted host command could not run")
}

type limitedOutput struct {
	bytes.Buffer
	truncated bool
}

func (output *limitedOutput) Write(value []byte) (int, error) {
	kept := min(len(value), MaximumOutputBytes-output.Len())
	output.truncated = output.truncated || kept < len(value)
	_, _ = output.Buffer.Write(value[:kept])
	return len(value), nil
}
