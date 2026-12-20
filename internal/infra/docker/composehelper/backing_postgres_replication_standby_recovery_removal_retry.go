package composehelper

import (
	"context"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/runner"
)

// ObserveInterruptedPostgresReplicationStandbyRemovalRetry reads back an
// expired removal grant. It returns either proof of the unchanged non-running
// candidate for a fresh grant, or the absence receipt for the prior grant.
func ObserveInterruptedPostgresReplicationStandbyRemovalRetry(ctx context.Context, commands runner.Runner,
	input PostgresReplicationStandbyInterruptionInput, prior backingchange.PostgresReplicationStandbyRemovalGrant,
	confirmClaim func(context.Context) error,
) (*backingchange.PostgresReplicationStandbyRemovalRetry, *backingchange.PostgresReplicationStandbyRemoved, error) {
	attempt, launch := input.Bridge.Standby.Scope.Attempt, input.Launch
	if ctx == nil || commands == nil || confirmClaim == nil || !prior.Replay || time.Now().Before(prior.ExpiresAt) ||
		prior.Validate(
			attempt,
			input.Create,
			input.Created,
			input.CreatedRevision,
			launch.Launch,
			launch.Revision,
			input.Actor,
		) != nil {
		return nil, nil, invalidReplicationProbe()
	}
	ctx, cancel := context.WithTimeout(ctx, 40*time.Second)
	defer cancel()
	current, err := observeInterruptedPostgresStandbyRemoval(
		ctx,
		commands,
		input,
		prior.Observation.ContainerID,
		confirmClaim,
	)
	if err != nil {
		return nil, nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, nil, err
	}
	return classifyInterruptedPostgresStandbyRemovalRetry(input, prior, current)
}

func classifyInterruptedPostgresStandbyRemovalRetry(
	input PostgresReplicationStandbyInterruptionInput,
	prior backingchange.PostgresReplicationStandbyRemovalGrant,
	current backingchange.PostgresReplicationStandbyRecoveryObservation,
) (*backingchange.PostgresReplicationStandbyRemovalRetry, *backingchange.PostgresReplicationStandbyRemoved, error) {
	attempt, launch := input.Bridge.Standby.Scope.Attempt, input.Launch
	if !prior.Replay || current.ObservedAt.Before(prior.ExpiresAt) {
		return nil, nil, invalidReplicationProbe()
	}
	if current.State == backingchange.PostgresReplicationStandbyAbsent {
		removed := backingchange.PostgresReplicationStandbyRemoved{
			GrantRevision: prior.Revision,
			Actor:         input.Actor,
			Observation:   current,
		}
		if err := removed.Validate(prior, attempt, input.Create, input.Created, input.CreatedRevision, launch.Launch, launch.Revision, input.Actor); err != nil {
			return nil, nil, err
		}
		return nil, &removed, nil
	}
	retry := backingchange.PostgresReplicationStandbyRemovalRetry{
		PriorGrantRevision: prior.Revision,
		Actor:              input.Actor,
		Observation:        current,
	}
	if err := retry.Validate(prior, attempt, input.Create, input.Created, input.CreatedRevision, launch.Launch, launch.Revision, input.Actor); err != nil {
		return nil, nil, err
	}
	return &retry, nil, nil
}
