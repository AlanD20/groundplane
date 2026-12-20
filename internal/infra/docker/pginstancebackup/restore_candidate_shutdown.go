package pginstancebackup

import (
	"context"
	"crypto/sha256"
	"strings"
	"time"

	"github.com/AlanD20/groundplane/internal/common/runner"
	"github.com/AlanD20/groundplane/pkg/errs"
)

// RestoreCandidateShutdown binds the stopped PostgreSQL cluster to the exact
// runtime and data inode verified before stopping it.
type RestoreCandidateShutdown struct {
	Verified      RestoreCandidateEvidence
	FinishedAt    time.Time
	ControlSHA256 [sha256.Size]byte
}

// ShutdownRestoreCandidate is replayable on the exact retained, stopped
// container. Its receipt must be durable before the storage transfer begins.
func (executor *Executor) ShutdownRestoreCandidate(ctx context.Context, request RestoreCandidateRequest,
	launch RestoreCandidateLaunch, verified RestoreCandidateEvidence,
) (RestoreCandidateShutdown, error) {
	if err := validateRestoreVerification(request, launch, verified); err != nil {
		return RestoreCandidateShutdown{}, err
	}
	observed, err := executor.observeRestoreCandidate(ctx, request, launch)
	if err != nil {
		return RestoreCandidateShutdown{}, err
	}
	if !observed.State.StartedAt.Equal(verified.StartedAt) {
		return RestoreCandidateShutdown{}, restoreShutdownConflict()
	}
	if observed.State.Running {
		storage, err := executor.restoreCandidateStorage(ctx, request, launch)
		if err != nil {
			return RestoreCandidateShutdown{}, err
		}
		if storage != verified.Storage {
			return RestoreCandidateShutdown{}, restoreShutdownConflict()
		}
		latest, err := executor.observeRestoreCandidate(ctx, request, launch)
		if err != nil {
			return RestoreCandidateShutdown{}, err
		}
		if latest.State.Status != "running" || !latest.State.Running ||
			!latest.State.StartedAt.Equal(verified.StartedAt) {
			return RestoreCandidateShutdown{}, restoreShutdownConflict()
		}
		if _, err := executor.docker(ctx, cleanupTime, "stop isolated restore candidate", "container", "stop",
			"--signal=SIGINT", "--time=25", launch.ContainerID); err != nil {
			return RestoreCandidateShutdown{}, err
		}
	}
	stopped, err := executor.observeRestoreCandidate(ctx, request, launch)
	if err != nil {
		return RestoreCandidateShutdown{}, err
	}
	if !cleanRestoreCandidateExit(stopped.State, verified.StartedAt) {
		return RestoreCandidateShutdown{}, restoreShutdownConflict()
	}
	control, err := executor.restoreShutdownControl(ctx, request)
	if err != nil {
		return RestoreCandidateShutdown{}, err
	}
	after, err := executor.observeRestoreCandidate(ctx, request, launch)
	if err != nil {
		return RestoreCandidateShutdown{}, err
	}
	if !cleanRestoreCandidateExit(after.State, verified.StartedAt) ||
		!after.State.FinishedAt.Equal(stopped.State.FinishedAt) {
		return RestoreCandidateShutdown{}, restoreShutdownConflict()
	}
	return RestoreCandidateShutdown{Verified: verified, FinishedAt: after.State.FinishedAt, ControlSHA256: control}, nil
}

func validateRestoreVerification(
	request RestoreCandidateRequest,
	launch RestoreCandidateLaunch,
	verified RestoreCandidateEvidence,
) error {
	if err := validateRestoreLaunch(request, launch); err != nil {
		return err
	}
	storage := verified.Storage
	if verified.ContainerID != launch.ContainerID || verified.ImageID != request.ImageID ||
		verified.StartedAt.IsZero() ||
		!strings.HasPrefix(verified.ServerVersion, "16.") ||
		verified.CatalogSHA256 != request.ExpectedCatalogSHA256 ||
		storage.Stage != request.Stage ||
		storage.DockerVolume != launch.StageVolumeName ||
		storage.DataDirectory != restoreDataDirectory ||
		storage.PayloadInode == 0 ||
		storage.DataInode == 0 ||
		storage.DataInode == storage.PayloadInode ||
		storage.DataDevice != storage.PayloadDevice {
		return restoreShutdownConflict()
	}
	return nil
}

func cleanRestoreCandidateExit(state toolCompletion, startedAt time.Time) bool {
	return state.Status == "exited" && !state.Running && !state.OOMKilled && state.ExitCode == 0 &&
		state.StartedAt.Equal(startedAt) && state.FinishedAt.After(startedAt)
}

func (executor *Executor) restoreShutdownControl(
	ctx context.Context,
	request RestoreCandidateRequest,
) ([sha256.Size]byte, error) {
	if err := executor.observeStage(ctx, request.Stage); err != nil {
		return [sha256.Size]byte{}, err
	}
	result, err := executor.commands.Run(ctx, runner.RunCmdOpts{
		Name: "docker", Args: []string{
			"--host=" + localDockerSocket, "container", "run", "--rm", "--pull=never", "--network=none",
			"--read-only", "--user=70:70", "--cap-drop=ALL", "--security-opt=no-new-privileges",
			"--pids-limit=64", "--log-driver=none", "--no-healthcheck", "--env=LC_ALL=C", "--env=TZ=UTC",
			"--mount=" + volumeMount(request.Stage.VolumeName(), restoreMountDirectory, true),
			"--entrypoint=/usr/local/bin/pg_controldata", request.ImageID, restoreClusterPath,
		}, Env: []string{"PATH=/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin", "LC_ALL=C"}, ReplaceEnv: true,
		Timeout: inspectionTime, CaptureLimitBytes: maximumOutput,
	})
	defer clear(result.Stdout)
	defer clear(result.Stderr)
	if ctx.Err() != nil {
		return [sha256.Size]byte{}, ctx.Err()
	}
	// PostgreSQL can print readable control data alongside a CRC warning.
	// Require both a clean report and the exact primary shutdown state.
	if err != nil || result.ExitCode != 0 || len(result.Stderr) != 0 || !reportsCleanRestoreShutdown(result.Stdout) {
		return [sha256.Size]byte{}, restoreShutdownConflict()
	}
	return sha256.Sum256(result.Stdout), nil
}

func reportsCleanRestoreShutdown(output []byte) bool {
	const field = "Database cluster state:"
	found := false
	for line := range strings.SplitSeq(string(output), "\n") {
		if rest, ok := strings.CutPrefix(line, field); ok {
			if found || strings.TrimSpace(rest) != "shut down" {
				return false
			}
			found = true
		}
	}
	return found
}

func restoreShutdownConflict() error {
	return errs.New(
		errs.KindStateConflict,
		"postgres restore candidate clean shutdown or verified storage cannot be confirmed",
	)
}
