package composehelper

import (
	"context"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/runner"
)

// ObserveInterruptedPostgresReplicationStandbyAccessRetirement classifies an
// expired grant's exact active stage and bind. It records no filesystem state
// and never dispatches Docker removal.
func ObserveInterruptedPostgresReplicationStandbyAccessRetirement(
	ctx context.Context,
	commands runner.Runner,
	input PostgresReplicationStandbyInterruptionInput,
	removal backingchange.PostgresReplicationStandbyRemovalGrant,
	previous backingchange.PostgresReplicationStandbyAccessRetirementGrant,
	confirmClaim func(context.Context) error,
) (backingchange.PostgresReplicationStandbyAccessRetirementRetryObservation, error) {
	var zero, observation backingchange.PostgresReplicationStandbyAccessRetirementRetryObservation
	original, launch := input.Bridge.Standby.Scope.Attempt, input.Launch
	if !previous.Replay || time.Now().Before(previous.ExpiresAt) ||
		previous.Validate(
			removal,
			original,
			input.Create,
			input.Created,
			input.CreatedRevision,
			launch.Launch,
			launch.Revision,
			input.Actor,
		) != nil {
		return zero, invalidReplicationProbe()
	}
	if err := withPostgresStandbyAccessRetirement(ctx, commands, input, removal, confirmClaim,
		func(ctx context.Context, stage PostgresReplicationAccessStaging, effects postgresStandbyAccessRetirementEffects) error {
			var err error
			observation, err = observePostgresStandbyAccessRetirementStage(ctx, stage, previous, effects)
			return err
		}); err != nil {
		return zero, err
	}
	observation.Actor = input.Actor
	if err := observation.Validate(removal, original, input.Create, input.Created, input.CreatedRevision,
		launch.Launch, launch.Revision, previous, input.Actor); err != nil {
		return zero, err
	}
	return observation, nil
}
