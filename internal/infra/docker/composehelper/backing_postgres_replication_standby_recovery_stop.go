package composehelper

import (
	"context"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/runner"
	"github.com/AlanD20/groundplane/pkg/errs"
)

// StopInterruptedPostgresReplicationStandby consumes an exact running standby
// grant. Exit readback retains the original placement and storage for the
// subsequent removal authority. Replay can only inspect.
func StopInterruptedPostgresReplicationStandby(ctx context.Context, commands runner.Runner,
	input PostgresReplicationStandbyInterruptionInput, grant backingchange.PostgresReplicationStandbyStopGrant,
	confirmClaim func(context.Context) error,
) (backingchange.PostgresReplicationStandbyStopped, error) {
	var zero backingchange.PostgresReplicationStandbyStopped
	attempt := input.Bridge.Standby.Scope.Attempt
	if ctx == nil || commands == nil || confirmClaim == nil || grant.Validate(attempt, input.Create, input.Created,
		input.CreatedRevision, input.Launch.Launch, input.Launch.Revision, input.Actor) != nil {
		return zero, invalidReplicationProbe()
	}
	ctx, cancel := context.WithTimeout(ctx, backingchange.PostgresReplicationStandbyStopWindow+40*time.Second)
	defer cancel()
	return stopInterruptedPostgresReplicationStandby(ctx, input, grant, confirmClaim,
		func(ctx context.Context) (backingchange.PostgresReplicationStandbyRecoveryObservation, error) {
			return ObserveInterruptedPostgresReplicationStandby(ctx, commands, input, confirmClaim)
		}, func(ctx context.Context, id string) error {
			result, err := runEntryCommand(ctx, commands, runner.RunCmdOpts{Name: DockerExecutable,
				Args: []string{
					"container",
					"stop",
					"--time=5",
					id,
				}, Timeout: 10 * time.Second, CaptureLimitBytes: 1024})
			clear(result.Stdout)
			return err
		})
}

func stopInterruptedPostgresReplicationStandby(ctx context.Context, input PostgresReplicationStandbyInterruptionInput,
	grant backingchange.PostgresReplicationStandbyStopGrant, confirmClaim func(context.Context) error,
	observe func(context.Context) (backingchange.PostgresReplicationStandbyRecoveryObservation, error),
	stop func(context.Context, string) error,
) (backingchange.PostgresReplicationStandbyStopped, error) {
	var zero backingchange.PostgresReplicationStandbyStopped
	attempt, launch := input.Bridge.Standby.Scope.Attempt, input.Launch
	current, err := observe(ctx)
	if err != nil {
		return zero, err
	}
	var stopErr error
	if current.State == backingchange.PostgresReplicationStandbyRunning && !grant.Replay {
		expected := grant.Observation
		expected.ObservedAt = current.ObservedAt
		if !current.Equal(expected) || current.ObservedAt.Before(grant.AdmittedAt) ||
			!current.ObservedAt.Before(grant.ExpiresAt) {
			return zero, invalidReplicationProbe()
		}
		dispatch, cancel := context.WithDeadline(ctx, grant.ExpiresAt)
		if err := confirmClaim(dispatch); err != nil {
			cancel()
			return zero, err
		}
		if err := dispatch.Err(); err != nil {
			cancel()
			return zero, err
		}
		stopErr = stop(dispatch, current.ContainerID)
		cancel()
		current, err = observe(ctx)
		if err != nil {
			return zero, errs.WrapJoined(errs.KindStateConflict, stopErr, err)
		}
	}
	stopped := backingchange.PostgresReplicationStandbyStopped{
		GrantRevision: grant.Revision,
		Actor:         input.Actor,
		Observation:   current,
	}
	if err := stopped.Validate(grant, attempt, input.Create, input.Created, input.CreatedRevision,
		launch.Launch, launch.Revision, input.Actor); err != nil {
		return zero, errs.WrapJoined(errs.KindStateConflict, stopErr, err)
	}
	return stopped, nil
}
