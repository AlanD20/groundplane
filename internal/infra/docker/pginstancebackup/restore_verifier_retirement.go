package pginstancebackup

import (
	"context"
	"encoding/json"
	"slices"
	"strings"

	"github.com/AlanD20/groundplane/internal/common/imageref"
	"github.com/AlanD20/groundplane/internal/common/workloadimage"
	"github.com/AlanD20/groundplane/pkg/errs"
)

// RetireRestoreVerifier accounts for the offline read-only holder from an
// interrupted restore on this attempt's staging volume. An unrelated occupant
// of the deterministic name blocks cleanup.
func (executor *RestoreExecutor) RetireRestoreVerifier(
	ctx context.Context,
	request RestoreCandidateRequest,
	pinnedTools string,
) error {
	if err := validateRestoreCandidate(request); err != nil {
		return err
	}
	runtime := &executor.runtime
	if !imageref.IsDigestPinned(pinnedTools) || pinnedTools != runtime.toolImage {
		return invalidRestoreVerifier()
	}
	tool := toolboxRequest{stage: request.Stage, phase: "verify", tool: "pg_verifybackup",
		arguments: []string{"--exit-on-error", clusterDirectory}}
	id, err := runtime.findContainer(ctx, tool.name())
	if err != nil || id == "" {
		return err
	}
	if err := runtime.observeStage(ctx, request.Stage); err != nil {
		return err
	}
	imageOutput, err := runtime.docker(
		ctx,
		inspectionTime,
		"inspect restore tools image",
		"image",
		"inspect",
		"--format",
		"{{.Id}}",
		pinnedTools,
	)
	if err != nil {
		return err
	}
	defer clear(imageOutput)
	imageID := strings.TrimSpace(string(imageOutput))
	if !workloadimage.LocalIDValid(imageID) {
		return invalidRestoreVerifier()
	}
	observe := func(ctx context.Context) (toolCompletion, error) {
		return runtime.observeRestoreVerifier(ctx, id, imageID, tool)
	}
	state, err := observe(ctx)
	if err != nil {
		return err
	}
	if state.Running {
		_, stopErr := runtime.docker(ctx, cleanupTime, "stop restore verifier", "container", "stop", "--time=15", id)
		state, err = observe(ctx)
		if err != nil || state.Running {
			return errs.WrapJoined(errs.KindStateConflict, invalidRestoreVerifier(), stopErr, err)
		}
	}
	if err := runtime.removeWriter(ctx, id); err != nil {
		return err
	}
	if current, err := runtime.findContainer(ctx, tool.name()); err != nil || current != "" {
		return errs.WrapJoined(errs.KindStateConflict, invalidRestoreVerifier(), err)
	}
	return nil
}

func (executor *Executor) observeRestoreVerifier(
	ctx context.Context,
	id, imageID string,
	tool toolboxRequest,
) (toolCompletion, error) {
	const format = `{"Id":{{json .Id}},"Name":{{json .Name}},"Image":{{json .Image}},` +
		`"Config":{"Image":{{json .Config.Image}},"Entrypoint":{{json .Config.Entrypoint}},"Cmd":{{json .Config.Cmd}},"User":{{json .Config.User}},"Labels":{{json .Config.Labels}}},` +
		`"HostConfig":{{json .HostConfig}},"Mounts":{{json .Mounts}},"State":{{json .State}}}`
	raw, err := executor.docker(
		ctx,
		inspectionTime,
		"inspect restore verifier",
		"container",
		"inspect",
		"--format",
		format,
		id,
	)
	if err != nil {
		return toolCompletion{}, err
	}
	defer clear(raw)
	var observed restoreCandidateInspection
	if json.Unmarshal(raw, &observed) != nil || observed.ID != id ||
		!matchesRestoreVerifier(executor.toolImage, imageID, tool, observed) {
		return toolCompletion{}, invalidRestoreVerifier()
	}
	state := observed.State
	if state.Paused || state.Restarting || state.Dead ||
		!(state.Status == "running" && state.Running && !state.StartedAt.IsZero() ||
			state.Status == "created" && !state.Running && state.StartedAt.IsZero() && state.FinishedAt.IsZero() ||
			state.Status == "exited" && !state.Running && !state.StartedAt.IsZero() && !state.FinishedAt.Before(state.StartedAt)) {
		return toolCompletion{}, invalidRestoreVerifier()
	}
	return state, nil
}

func matchesRestoreVerifier(
	pinnedImage, imageID string,
	tool toolboxRequest,
	observed restoreCandidateInspection,
) bool {
	config, host := observed.Config, observed.HostConfig
	if observed.Name != "/"+tool.name() || observed.Image != imageID || config.Image != pinnedImage ||
		config.User != "70:70" || !slices.Equal(config.Entrypoint, []string{tool.entrypoint()}) ||
		!slices.Equal(config.Command, tool.arguments) || config.Labels[AttemptLabel] != tool.stage.AttemptID ||
		host.NetworkMode != "none" || !host.ReadonlyRootfs || host.Privileged || host.AutoRemove ||
		host.PublishAll || len(host.PortBindings) != 0 || len(host.Tmpfs) != 0 ||
		host.PidMode == "host" || strings.HasPrefix(host.PidMode, "container:") ||
		host.IpcMode == "host" || strings.HasPrefix(host.IpcMode, "container:") ||
		len(host.CapAdd) != 0 || len(host.CapDrop) != 1 || strings.TrimPrefix(host.CapDrop[0], "CAP_") != "ALL" ||
		len(
			host.SecurityOpt,
		) != 1 || host.SecurityOpt[0] != "no-new-privileges" && host.SecurityOpt[0] != "no-new-privileges:true" ||
		(host.RestartPolicy.Name != "no" && host.RestartPolicy.Name != "") || len(observed.Mounts) != 1 {
		return false
	}
	mount := observed.Mounts[0]
	return mount.Type == "volume" && mount.Name == tool.stage.VolumeName() &&
		mount.Destination == stageDirectory && !mount.Writable
}

func invalidRestoreVerifier() error {
	return errs.New(
		errs.KindStateConflict,
		"interrupted PostgreSQL verifier differs from its isolated read-only runtime",
	)
}
