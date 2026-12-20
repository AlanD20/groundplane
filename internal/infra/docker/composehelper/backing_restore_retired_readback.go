package composehelper

import (
	"context"
	"path/filepath"
	"strings"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/runner"
	"github.com/AlanD20/groundplane/internal/infra/docker/backingfence"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

type PostgresRetiredCleanupInput struct {
	AgentID     string
	VolumeRoot  string
	Retired     backingchange.FenceTarget
	Fence       backingfence.Observation
	RetiredData backingchange.PostgresStorageIdentity
	Active      backingchange.FenceTarget
	ActiveData  backingchange.PostgresStorageIdentity
}

type PostgresRetiredCleanupReadback struct {
	Retired           backingfence.Observation
	RetiredData       backingchange.PostgresStorageIdentity
	RetiredDockerName string
	Active            backingfence.Observation
	ActiveData        backingchange.PostgresStorageIdentity
	ObservedAt        time.Time
}

// ObservePostgresRetiredCleanup checks both native container generations,
// descriptor-confined data identities and local Docker mount references. The
// caller supplies exact targets from current cleanup authority. The readback
// never removes resources and a missing container is never credited.
func ObservePostgresRetiredCleanup(ctx context.Context, taskRunner runner.Runner, input PostgresRetiredCleanupInput,
) (_ PostgresRetiredCleanupReadback, resultErr error) {
	var zero PostgresRetiredCleanupReadback
	if ctx == nil || taskRunner == nil {
		return zero, invalidPostgresRetiredCleanup()
	}
	if _, bounded := ctx.Deadline(); !bounded || validatePostgresRetiredCleanupInput(input) != nil {
		return zero, invalidPostgresRetiredCleanup()
	}
	if err := ctx.Err(); err != nil {
		return zero, err
	}
	observer, err := localPostgresRollbackObserver(input.AgentID, input.VolumeRoot)
	if err != nil {
		return zero, err
	}
	engine, err := backingfence.New(input.VolumeRoot)
	if err != nil {
		return zero, err
	}
	defer func() {
		if err := engine.Close(); err != nil {
			resultErr = errs.WrapJoined(errs.KindRequestFailed, resultErr, err)
		}
	}()
	commands := postgresRollbackAgentRunner{Runner: taskRunner}
	return checkPostgresRetiredCleanup(ctx, input, engine.Inspect,
		func(ctx context.Context, target backingchange.FenceTarget) (backingchange.PostgresStorageIdentity, error) {
			identity, err := InspectPostgresRetainedData(ctx, input.VolumeRoot, target)
			return backingchange.PostgresStorageIdentity(identity), err
		}, func(ctx context.Context) error {
			return inspectPostgresRetiredDockerReferences(ctx, commands, input, observer)
		})
}

func validatePostgresRetiredCleanupInput(input PostgresRetiredCleanupInput) error {
	retired, active, stopped := input.Retired, input.Active, input.Fence
	if retired.Validate() != nil || active.Validate() != nil || retired.Engine != backingchange.Postgres ||
		active.Engine != backingchange.Postgres ||
		retired.ProjectID != active.ProjectID ||
		retired.EnvironmentID != active.EnvironmentID ||
		retired.ServiceID != active.ServiceID ||
		retired.ContainerID == active.ContainerID ||
		retired.DataVolumeID == active.DataVolumeID ||
		retired.DataVolumeKey == active.DataVolumeKey ||
		!input.RetiredData.Valid() ||
		!input.ActiveData.Valid() ||
		input.ActiveData == input.RetiredData ||
		stopped.ContainerID != retired.ContainerID ||
		!stopped.StartedAt.Equal(retired.StartedAt) ||
		stopped.Status != backingfence.Exited ||
		stopped.ExitCode != 0 ||
		!stopped.Fenced() ||
		!stopped.FinishedAt.After(stopped.StartedAt) {
		return invalidPostgresRetiredCleanup()
	}
	return nil
}

func checkPostgresRetiredCleanup(ctx context.Context, input PostgresRetiredCleanupInput,
	inspect func(context.Context, backingchange.FenceTarget) (backingfence.Observation, error),
	storage func(context.Context, backingchange.FenceTarget) (backingchange.PostgresStorageIdentity, error),
	census func(context.Context) error,
) (PostgresRetiredCleanupReadback, error) {
	var zero PostgresRetiredCleanupReadback
	if err := validatePostgresRetiredCleanupInput(input); err != nil {
		return zero, err
	}
	var lastActive backingfence.Observation
	for pass := range 2 {
		retiredStorage, err := storage(ctx, input.Retired)
		if err != nil {
			return zero, err
		}
		activeStorage, err := storage(ctx, input.Active)
		if err != nil {
			return zero, err
		}
		if retiredStorage != input.RetiredData || activeStorage != input.ActiveData {
			return zero, invalidPostgresRetiredCleanup()
		}
		retired, err := inspect(ctx, input.Retired)
		if err != nil {
			return zero, err
		}
		active, err := inspect(ctx, input.Active)
		if err != nil {
			return zero, err
		}
		if retired.ContainerID != input.Fence.ContainerID || retired.Status != backingfence.Exited ||
			!retired.RestartDisabled ||
			retired.ExitCode != 0 ||
			!retired.StartedAt.Equal(input.Fence.StartedAt) ||
			!retired.FinishedAt.Equal(input.Fence.FinishedAt) ||
			active.Status != backingfence.Running ||
			active.ContainerID != input.Active.ContainerID ||
			!active.StartedAt.Equal(input.Active.StartedAt) ||
			pass > 0 && active.RestartDisabled != lastActive.RestartDisabled {
			return zero, invalidPostgresRetiredCleanup()
		}
		lastActive = active
		if pass == 0 {
			if err := census(ctx); err != nil {
				return zero, err
			}
		}
	}
	if err := ctx.Err(); err != nil {
		return zero, err
	}
	return PostgresRetiredCleanupReadback{Retired: input.Fence, RetiredData: input.RetiredData,
		RetiredDockerName: "gp_vol_" + strings.ToLower(input.Retired.DataVolumeID), Active: lastActive,
		ActiveData: input.ActiveData, ObservedAt: time.Now().UTC()}, nil
}

func inspectPostgresRetiredDockerReferences(ctx context.Context, taskRunner runner.Runner,
	input PostgresRetiredCleanupInput, observer postgresRollbackObserver,
) error {
	retired := input.Retired
	dir := filepath.Join(input.VolumeRoot, "platform", retired.ProjectID, retired.EnvironmentID)
	project := "gp-" + strings.ToLower(retired.EnvironmentID)
	volume := &agentpb.ComposeVolume{VolumeId: retired.DataVolumeID, ComposeName: retired.DataVolumeKey,
		DockerName: "gp_vol_" + strings.ToLower(retired.DataVolumeID), ExpectedLabels: []*agentpb.LabelPair{
			{Key: "com.groundplane.managed", Value: "true"}, {Key: "com.groundplane.kind", Value: "volume"},
			{
				Key:   "com.groundplane.project-id",
				Value: retired.ProjectID,
			}, {Key: "com.groundplane.environment-id", Value: retired.EnvironmentID},
			{Key: "com.groundplane.tenant-id", Value: ""},
		}}
	// This shares the same whole-daemon volume and mount census as dormant
	// retirement. Runtime shape and the exact prior clean stop are checked
	// independently with the native Docker client.
	spec := dormantPostgresSpec{
		artifact: &agentpb.ComposeArtifact{ProjectName: project, AuthorizedVolumeDir: dir},
		data:     volume,
	}
	selected := filepath.Join(dir, retired.DataVolumeKey)
	mountpoint, err := readDormantRetirementVolumes(ctx, taskRunner, spec, selected)
	if err != nil {
		return err
	}
	if mountpoint == "" {
		return invalidPostgresRetiredCleanup()
	}
	present, err := readDormantRetirementContainers(
		ctx,
		taskRunner,
		spec,
		selected,
		mountpoint,
		retired.ContainerID,
		observer,
	)
	if err != nil {
		return err
	}
	if !present {
		return invalidPostgresRetiredCleanup()
	}
	return nil
}

func invalidPostgresRetiredCleanup() error {
	return errs.New(
		errs.KindStateConflict,
		"PostgreSQL retired cleanup requires its exact cleanly fenced generation and separate active storage",
	)
}
