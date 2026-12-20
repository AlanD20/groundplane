package composehelper

import (
	"context"
	"encoding/json"
	"slices"
	"sort"

	"github.com/AlanD20/groundplane/internal/common/postgres16protocol"
	"github.com/AlanD20/groundplane/internal/common/runner"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

type postgresSocketInspection struct {
	Name    string            `json:"Name"`
	Driver  string            `json:"Driver"`
	Scope   string            `json:"Scope"`
	Options map[string]string `json:"Options"`
	Labels  map[string]string `json:"Labels"`
}

func capturedPostgresSocket(artifact *agentpb.ComposeArtifact) (*postgres16protocol.SocketVolume, error) {
	var socket *postgres16protocol.SocketVolume
	for _, service := range artifact.GetServices() {
		if service.GetPostgresToolsImage() == "" {
			continue
		}
		volume, err := postgres16protocol.SelectSocketVolume(artifact, service)
		if err != nil {
			return nil, err
		}
		if volume != nil {
			if socket != nil {
				return nil, errs.New(
					errs.KindStateConflict,
					"captured backing runtime defines more than one PostgreSQL socket",
				)
			}
			socket = volume
		}
	}
	return socket, nil
}

// ensurePostgresSocketVolume is only allowed to create during the typed
// backing provisioning operation. A normal release can require an existing
// socket, so Docker Compose cannot silently adopt a foreign volume.
func ensurePostgresSocketVolume(ctx context.Context, taskRunner runner.Runner, socket *postgres16protocol.SocketVolume,
	create bool,
) error {
	if socket == nil {
		return nil
	}
	present, err := inspectPostgresSocketVolume(ctx, taskRunner, *socket)
	if err != nil || present {
		return err
	}
	if !create {
		return errs.New(errs.KindStateConflict, "captured PostgreSQL socket volume is missing")
	}
	labels := socket.Labels()
	labels["com.docker.compose.project"] = socket.ProjectName()
	labels["com.docker.compose.volume"] = postgres16protocol.SocketVolumeComposeName
	keys := make([]string, 0, len(labels))
	for key := range labels {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	arguments := []string{"volume", "create", "--driver", "local"}
	for _, key := range keys {
		arguments = append(arguments, "--label", key+"="+labels[key])
	}
	arguments = append(arguments, socket.DockerName())
	result, err := runPostgresSocketVolumeCommand(ctx, taskRunner, arguments...)
	defer clear(result.Stdout)
	defer clear(result.Stderr)
	if err != nil || result.ExitCode != 0 {
		return errs.New(errs.KindRequestFailed, "could not create the captured PostgreSQL socket volume")
	}
	present, err = inspectPostgresSocketVolume(ctx, taskRunner, *socket)
	if err != nil {
		return err
	}
	if !present {
		return errs.New(errs.KindStateConflict, "created PostgreSQL socket volume could not be verified")
	}
	return nil
}

func inspectPostgresSocketVolume(ctx context.Context, taskRunner runner.Runner,
	socket postgres16protocol.SocketVolume,
) (bool, error) {
	if socket.Validate() != nil {
		return false, errs.New(errs.KindValidationFailed, "captured PostgreSQL socket volume identity is invalid")
	}
	result, err := runPostgresSocketVolumeCommand(
		ctx,
		taskRunner,
		"volume",
		"inspect",
		"--format",
		"{{json .}}",
		socket.DockerName(),
	)
	defer clear(result.Stdout)
	defer clear(result.Stderr)
	if ctx.Err() != nil {
		return false, ctx.Err()
	}
	if err != nil && result.ExitCode == 1 {
		return false, nil
	}
	if err != nil || result.ExitCode != 0 {
		return false, errs.New(errs.KindRequestFailed, "could not inspect the captured PostgreSQL socket volume")
	}
	var observed postgresSocketInspection
	if json.Unmarshal(result.Stdout, &observed) != nil || observed.Name != socket.DockerName() ||
		observed.Driver != "local" || observed.Scope != "local" || len(observed.Options) != 0 || !socket.MatchesDockerLabels(observed.Labels) {
		return false, errs.New(
			errs.KindStateConflict,
			"PostgreSQL socket volume differs from its capture or belongs to another runtime",
		)
	}
	return true, nil
}

func runPostgresSocketVolumeCommand(
	ctx context.Context,
	taskRunner runner.Runner,
	arguments ...string,
) (runner.Result, error) {
	return taskRunner.Run(ctx, runner.RunCmdOpts{Name: DockerExecutable, Args: arguments, Dir: WorkDirectory,
		Env: slices.Clone(fixedEnvironment), ReplaceEnv: true, CaptureLimitBytes: 32 * 1024})
}
