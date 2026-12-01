package repositorybuilder

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"io"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"time"

	"github.com/AlanD20/groundplane/internal/common/runner"
	"github.com/AlanD20/groundplane/pkg/errs"
	"golang.org/x/sys/unix"
)

// Execute builds an OCI archive in the selected attempt's private spool. The
// builder has no access to the caller's workspace or publication credentials.
// The caller discards destination bytes on error and must control its writes.
func (builder *Builder) Execute(
	ctx context.Context,
	input Input,
	destination io.Writer,
) (artifact Artifact, failure error) {
	plan, err := builder.plan(input)
	if err != nil {
		return Artifact{}, err
	}
	if destination == nil {
		return Artifact{}, errs.New(errs.KindValidationFailed, "managed image build archive destination is required")
	}
	if err := validateWorkspace(input); err != nil {
		return Artifact{}, err
	}
	if err := builder.ValidateHost(ctx); err != nil {
		return Artifact{}, err
	}
	state, err := builder.lockState(ctx)
	if err != nil {
		return Artifact{}, err
	}
	defer state.close()
	if err := builder.proveAbsent(ctx, state.root, plan); err != nil {
		return Artifact{}, err
	}
	if err := state.claim(plan); err != nil {
		return Artifact{}, err
	}
	var stopBeforeRelease, startupUncertain bool
	defer func() {
		cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), 45*time.Second)
		defer cancel()
		if !stopBeforeRelease {
			// Withhold the claim if startup could still be completing or the
			// exact detached unit could not be proved stopped.
			if err := builder.stop(cleanup, plan); err != nil {
				artifact, failure = Artifact{}, err
				return
			}
		}
		if startupUncertain {
			return // Reconcile the exact lease after an uncertain unit submission.
		}
		if err := state.release(plan); err != nil {
			artifact, failure = Artifact{}, err
		}
	}()
	if err := state.root.Mkdir(plan.key, 0o700); err != nil {
		return Artifact{}, stateConflict()
	}
	// BuildKit opens the named OCI output with os.Create and an unrestricted
	// file mode. Pre-create the exact destination so truncation retains privacy.
	output, err := state.root.OpenFile(filepath.Join(plan.key, outputName),
		os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o600)
	if err != nil {
		return Artifact{}, stateConflict()
	}
	if err := output.Close(); err != nil {
		return Artifact{}, stateConflict()
	}
	build, cancel := context.WithTimeout(ctx, builder.config.Timeout)
	defer cancel()
	if err := builder.start(build, plan); err != nil {
		startupUncertain = true
		return Artifact{}, err
	}
	result, err := builder.commands.Run(build, builder.buildCommand(plan))
	if err != nil || result.ExitCode != 0 {
		return Artifact{}, buildFailure(build, "managed image build failed")
	}
	if err := builder.stop(build, plan); err != nil {
		return Artifact{}, err
	}
	stopBeforeRelease = true
	return builder.archive(build, state.root, plan, destination)
}

// Reconcile cleans up only the recorded attempt. It never adopts a same-name
// process or workspace without the matching owner and durable lease.
func (builder *Builder) Reconcile(ctx context.Context, input Input) error {
	plan, err := builder.identity(input)
	if err != nil {
		return err
	}
	state, err := builder.lockState(ctx)
	if err != nil {
		return err
	}
	defer state.close()
	owner, err := state.owner()
	if err != nil {
		return err
	}
	if owner != plan.description {
		return builder.proveAbsent(ctx, state.root, plan)
	}
	if err := builder.stop(ctx, plan); err != nil {
		return err
	}
	return state.release(plan)
}

func (builder *Builder) buildCommand(plan buildPlan) runner.RunCmdOpts {
	input := plan.input
	archive := filepath.Join(plan.spool, outputName)
	limit := strconv.FormatInt(builder.config.OutputBytes, 10)
	args := []string{
		"-eu", "-c", `printf '%s\n' "$$" > "$1/cgroup.procs"
shift
exec "$@"`, "groundplane-repository-build-client", filepath.Join(cgroupRoot, managedSlice, plan.unit), prlimit,
		"--fsize=" + limit + ":" + limit, "--", builder.config.Buildctl,
		"--addr=unix://" + plan.socket, "build", "--progress=quiet", "--frontend=dockerfile.v0",
		"--local=context=" + filepath.Join(input.Workspace, input.Context), "--local=dockerfile=" + input.Workspace,
		"--opt=filename=" + input.Dockerfile, "--opt=platform=" + input.Platform,
		"--output=type=oci,dest=" + archive,
	}
	if input.Stage != "" {
		args = append(args, "--opt=target="+input.Stage)
	}
	for _, key := range slices.Sorted(maps.Keys(input.Arguments)) {
		args = append(args, "--opt=build-arg:"+key+"="+input.Arguments[key])
	}
	return runner.RunCmdOpts{
		Name: "/bin/sh", Args: args, ReplaceEnv: true,
		Env: []string{
			"LANG=C",
			"LC_ALL=C",
			"PATH=/usr/bin:/bin",
			"HOME=" + plan.spool,
			"DOCKER_CONFIG=" + plan.spool,
			// Anonymous registry token fetching uses the isolated daemon's DNS.
			"BUILDKIT_NO_CLIENT_TOKEN=1",
		},
		Timeout: builder.config.Timeout, CaptureLimitBytes: 64 << 10,
	}
}

func (builder *Builder) archive(
	ctx context.Context,
	root *os.Root,
	plan buildPlan,
	destination io.Writer,
) (Artifact, error) {
	file, err := root.OpenFile(filepath.Join(plan.key, outputName), os.O_RDONLY|unix.O_NOFOLLOW|unix.O_NONBLOCK, 0)
	if err != nil {
		return Artifact{}, stateConflict()
	}
	defer file.Close()
	info, err := file.Stat()
	if err != nil || !info.Mode().IsRegular() || !rootOwned(info, 0o022) ||
		info.Size() <= 0 || info.Size() > builder.config.OutputBytes {
		return Artifact{}, stateConflict()
	}
	digest := sha256.New()
	source := io.LimitReader(&canceledReader{ctx: ctx, source: file}, builder.config.OutputBytes+1)
	count, err := io.Copy(io.MultiWriter(destination, digest), source)
	if err != nil || count != info.Size() {
		return Artifact{}, buildFailure(ctx, "managed image archive could not be copied completely")
	}
	if err := ctx.Err(); err != nil {
		return Artifact{}, err
	}
	return Artifact{Bytes: count, SHA256: "sha256:" + hex.EncodeToString(digest.Sum(nil))}, nil
}

type canceledReader struct {
	ctx    context.Context
	source io.Reader
}

func (reader *canceledReader) Read(buffer []byte) (int, error) {
	if err := reader.ctx.Err(); err != nil {
		return 0, err
	}
	return reader.source.Read(buffer)
}
