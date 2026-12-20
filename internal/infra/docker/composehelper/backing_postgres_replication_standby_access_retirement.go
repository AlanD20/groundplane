package composehelper

import (
	"context"
	"errors"
	"path/filepath"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/environmentpath"
	"github.com/AlanD20/groundplane/internal/common/runner"
	"github.com/AlanD20/groundplane/internal/infra/docker/backingfence"
)

// RetireInterruptedPostgresReplicationStandbyAccess only changes the exact
// standby access bind. Replay never dispatches another Docker volume removal.
func RetireInterruptedPostgresReplicationStandbyAccess(
	ctx context.Context,
	commands runner.Runner,
	input PostgresReplicationStandbyInterruptionInput,
	removal backingchange.PostgresReplicationStandbyRemovalGrant,
	grant backingchange.PostgresReplicationStandbyAccessRetirementGrant,
	confirmClaim func(context.Context) error,
) (backingchange.PostgresReplicationStandbyAccessRetired, error) {
	var zero backingchange.PostgresReplicationStandbyAccessRetired
	now := time.Now().UTC()
	standby, placement, launch := input.Bridge.Standby, input.Create.Preflight.Placement, input.Launch
	scope := standby.Scope
	if grant.Validate(
		removal,
		scope.Attempt,
		input.Create,
		input.Created,
		input.CreatedRevision,
		launch.Launch,
		launch.Revision,
		input.Actor,
	) != nil ||
		now.Before(grant.AdmittedAt) || grant.Replay == now.Before(grant.ExpiresAt) {
		return zero, invalidReplicationProbe()
	}
	if err := withPostgresStandbyAccessRetirement(ctx, commands, input, removal, confirmClaim,
		func(ctx context.Context, stage PostgresReplicationAccessStaging, effects postgresStandbyAccessRetirementEffects) error {
			return retirePostgresStandbyAccessStage(ctx, stage, grant, effects)
		}); err != nil {
		return zero, err
	}
	retired := backingchange.PostgresReplicationStandbyAccessRetired{GrantRevision: grant.Revision, Actor: input.Actor,
		AccessVolume: placement.AccessVolume, AccessStorage: placement.AccessStorage, ObservedAt: time.Now().UTC()}
	if err := retired.Validate(grant, removal, scope.Attempt, input.Create, input.Created, input.CreatedRevision, launch.Launch, launch.Revision, input.Actor); err != nil {
		return zero, err
	}
	return retired, nil
}

func withPostgresStandbyAccessRetirement(
	ctx context.Context,
	commands runner.Runner,
	input PostgresReplicationStandbyInterruptionInput,
	removal backingchange.PostgresReplicationStandbyRemovalGrant,
	confirmClaim func(context.Context) error,
	run func(context.Context, PostgresReplicationAccessStaging, postgresStandbyAccessRetirementEffects) error,
) (resultErr error) {
	if ctx == nil || commands == nil || confirmClaim == nil || !input.valid(time.Now().UTC()) {
		return invalidReplicationProbe()
	}
	standby, placement := input.Bridge.Standby, input.Create.Preflight.Placement
	scope, stage := standby.Scope, input.Storage.AccessStage
	parent, err := environmentpath.Derive(
		scope.VolumeRoot,
		environmentpath.Scope{ProjectKind: environmentpath.ProjectKindBacking,
			ProjectID: scope.Plan.BackingProject, EnvironmentID: scope.Plan.Environment},
	)
	if err != nil || stage.Storage != placement.AccessStorage ||
		stage.Directory != filepath.Join(parent, placement.AccessVolume) ||
		placement.AccessVolume != privatePostgresStandbyAccessVolume(standby) {
		return invalidReplicationProbe()
	}
	observer, err := localPostgresRollbackObserver(input.Actor.AgentID, scope.VolumeRoot)
	if err != nil {
		return err
	}
	fence, err := backingfence.New(scope.VolumeRoot)
	if err != nil {
		return err
	}
	defer func() { resultErr = errors.Join(resultErr, fence.Close()) }()
	ctx, cancel := context.WithTimeout(
		ctx,
		backingchange.PostgresReplicationStandbyAccessRetirementWindow+40*time.Second,
	)
	defer cancel()
	attest := func(ctx context.Context) error {
		if err := confirmClaim(ctx); err != nil {
			return err
		}
		return attestPostgresSlotSourceWithSeed(
			ctx,
			commands,
			scope,
			fence.Inspect,
			standby.Seed.Launch.HelperContainerID,
		)
	}
	readDocker := func(ctx context.Context) (bool, error) {
		if err := attest(ctx); err != nil {
			return false, err
		}
		return inspectPostgresStandbyAccessRetirementDocker(ctx, commands, input, removal, observer)
	}
	removeVolume := func(ctx context.Context) error {
		if err := confirmClaim(ctx); err != nil {
			return err
		}
		result, err := runEntryCommand(ctx, commands, runner.RunCmdOpts{Name: DockerExecutable,
			Args: []string{
				"volume",
				"rm",
				"--",
				placement.AccessVolume,
			}, Timeout: 10 * time.Second, CaptureLimitBytes: 1024})
		clear(result.Stdout)
		return err
	}
	effects := postgresStandbyAccessRetirementEffects{
		readDocker:    readDocker,
		removeVolume:  removeVolume,
		attest:        attest,
		validateFiles: func(ctx context.Context) error { return confirmInterruptedPostgresStandbyAccessFiles(ctx, input) },
	}
	return run(ctx, stage, effects)
}

type postgresStandbyAccessRetirementEffects struct {
	readDocker    func(context.Context) (bool, error)
	removeVolume  func(context.Context) error
	attest        func(context.Context) error
	validateFiles func(context.Context) error
}
