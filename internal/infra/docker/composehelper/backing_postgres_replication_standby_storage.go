package composehelper

import (
	"context"
	"path/filepath"
	"strings"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/environmentpath"
	"github.com/AlanD20/groundplane/internal/common/runner"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/docker/instancestage"
	"github.com/AlanD20/groundplane/internal/infra/docker/pginstancebackup"
)

type PostgresReplicationStandbyStorage struct {
	SeedExecutor *pginstancebackup.Executor
	SeedRequest  pginstancebackup.ReplicationSeedRequest
	SeedStage    *instancestage.Stage
	AccessStage  PostgresReplicationAccessStaging
	Files        PostgresReplicationAccessFiles
	CreateGrant  backingchange.PostgresReplicationStandbyCreateGrant
}

// Confirm checks exact seed and protected access directories and permits
// only their recorded Docker users. The caller also holds and checks the
// native Work claim around the physical operation.
func (storage PostgresReplicationStandbyStorage) Confirm(
	ctx context.Context,
	commands runner.Runner,
	input PostgresReplicationStandbyInput,
	placement backingchange.PostgresReplicationStandbyPlacement,
	containerID string,
	started bool,
) error {
	state := "created"
	if started {
		state = "running"
	}
	return storage.confirm(ctx, commands, input, placement, containerID, state, false)
}

func (storage PostgresReplicationStandbyStorage) ConfirmPrivatePromotion(ctx context.Context, commands runner.Runner,
	input PostgresReplicationStandbyInput, placement backingchange.PostgresReplicationStandbyPlacement,
) error {
	return storage.confirm(ctx, commands, input, placement, input.ContainerID, "running", true)
}

func (storage PostgresReplicationStandbyStorage) confirm(
	ctx context.Context,
	commands runner.Runner,
	input PostgresReplicationStandbyInput,
	placement backingchange.PostgresReplicationStandbyPlacement,
	containerID, state string,
	promoted bool,
) error {
	if err := storage.confirmVolumeConsumers(ctx, commands, input, placement, containerID, state); err != nil {
		return err
	}
	confirmSeed := storage.SeedExecutor.ConfirmReplicationSeedForStandby
	if promoted {
		confirmSeed = storage.SeedExecutor.ConfirmPromotedReplicationSeed
	}
	return confirmSeed(ctx, storage.SeedRequest, storage.SeedStage, input.Seed)
}

func (storage PostgresReplicationStandbyStorage) confirmVolumeConsumers(
	ctx context.Context,
	commands runner.Runner,
	input PostgresReplicationStandbyInput,
	placement backingchange.PostgresReplicationStandbyPlacement,
	containerID, state string,
) error {
	if (containerID != "" && !validReplicationDockerID(containerID)) || (state != "created" && containerID == "") ||
		storage.CreateGrant.Preflight.Placement != placement {
		return invalidReplicationProbe()
	}
	if err := storage.confirmAccessInputs(ctx, commands, input, placement); err != nil {
		return err
	}
	if err := confirmPostgresReplicationAccessVolume(ctx, commands, input.Scope.Attempt.ID, storage.AccessStage, storage.CreateGrant); err != nil {
		return err
	}
	for _, owner := range []struct{ volume, retained string }{
		{placement.StageVolume, input.Seed.Launch.HelperContainerID}, {placement.AccessVolume, ""},
	} {
		if err := confirmPostgresReplicationVolumeConsumers(ctx, commands, owner.volume, owner.retained, containerID, state); err != nil {
			return err
		}
	}
	return ctx.Err()
}

func (storage PostgresReplicationStandbyStorage) confirmBeforeAccessVolume(ctx context.Context, commands runner.Runner,
	input PostgresReplicationStandbyInput, placement backingchange.PostgresReplicationStandbyPlacement,
) error {
	if err := storage.confirmAccessInputs(ctx, commands, input, placement); err != nil {
		return err
	}
	if err := confirmPostgresReplicationVolumeConsumers(ctx, commands, placement.StageVolume, input.Seed.Launch.HelperContainerID, "", "created"); err != nil {
		return err
	}
	if err := storage.SeedExecutor.ConfirmReplicationSeedForStandby(ctx, storage.SeedRequest, storage.SeedStage, input.Seed); err != nil {
		return err
	}
	return requirePostgresReplicationAccessVolumeVacancy(ctx, commands, placement.AccessVolume)
}

func (storage PostgresReplicationStandbyStorage) confirmAccessInputs(ctx context.Context, commands runner.Runner,
	input PostgresReplicationStandbyInput, placement backingchange.PostgresReplicationStandbyPlacement,
) error {
	attempt := input.Scope.Attempt
	parent, err := environmentpath.Derive(
		input.Scope.VolumeRoot,
		environmentpath.Scope{ProjectKind: environmentpath.ProjectKindBacking,
			ProjectID: input.Scope.Plan.BackingProject, EnvironmentID: input.Scope.Plan.Environment},
	)
	if ctx == nil || commands == nil || storage.SeedExecutor == nil || storage.SeedStage == nil ||
		err != nil || storage.AccessStage.Directory != filepath.Join(parent, placement.AccessVolume) ||
		placement.Validate(attempt.ID) != nil || storage.Files.AttemptID != attempt.ID ||
		!workexecution.SameAssignment(
			storage.SeedRequest.Attempt,
			attempt,
		) || placement.AccessStorage != storage.AccessStage.Storage ||
		placement.StandbyConfig != storage.Files.StandbyConfig || placement.StageVolume != input.Seed.Launch.StageVolume ||
		placement.StageStorage != input.Seed.Launch.StageStorage || placement.DataStorage != input.Seed.Data ||
		placement.ManifestSHA256 != input.Seed.ManifestSHA256 {
		return invalidReplicationProbe()
	}
	return ConfirmPostgresReplicationAccessStaging(
		ctx,
		storage.AccessStage,
		PostgresReplicationStandbyAccess,
		storage.Files,
	)
}

func confirmPostgresReplicationVolumeConsumers(
	ctx context.Context,
	commands runner.Runner,
	volume, retained, candidate, state string,
) error {
	result, err := runEntryCommand(ctx, commands, runner.RunCmdOpts{Name: DockerExecutable,
		Args: []string{
			"container",
			"ls",
			"--all",
			"--no-trunc",
			"--filter",
			"volume=" + volume,
			"--format",
			"{{.ID}}|{{.State}}",
		},
		CaptureLimitBytes: 4096})
	defer clear(result.Stdout)
	if err != nil || !matchesPostgresReplicationVolumeConsumers(string(result.Stdout), retained, candidate, state) {
		return invalidReplicationProbe()
	}
	return nil
}

func matchesPostgresReplicationVolumeConsumers(rows, retained, candidate, candidateState string) bool {
	if rows == "" {
		return retained == "" && candidate == ""
	}
	rows, valid := strings.CutSuffix(rows, "\n")
	if !valid {
		return false
	}
	for _, row := range strings.Split(rows, "\n") {
		id, state, valid := strings.Cut(row, "|")
		if !valid || !validReplicationDockerID(id) {
			return false
		}
		switch {
		case id == retained && state == "exited":
			retained = ""
		case id == candidate && state == candidateState:
			candidate = ""
		default:
			return false
		}
	}
	return retained == "" && candidate == ""
}
