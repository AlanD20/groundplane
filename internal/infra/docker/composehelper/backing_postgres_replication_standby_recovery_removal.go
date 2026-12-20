package composehelper

import (
	"context"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/runner"
	"github.com/AlanD20/groundplane/pkg/errs"
)

// RemoveInterruptedPostgresReplicationStandby removes only the granted
// non-running container. The private volumes stay in custody. A replay only
// verifies positive absence by the deterministic name and the held full ID.
func RemoveInterruptedPostgresReplicationStandby(ctx context.Context, commands runner.Runner,
	input PostgresReplicationStandbyInterruptionInput, grant backingchange.PostgresReplicationStandbyRemovalGrant,
	confirmClaim func(context.Context) error,
) (backingchange.PostgresReplicationStandbyRemoved, error) {
	var zero backingchange.PostgresReplicationStandbyRemoved
	attempt, launch := input.Bridge.Standby.Scope.Attempt, input.Launch
	if ctx == nil || commands == nil || confirmClaim == nil || grant.Validate(attempt, input.Create, input.Created,
		input.CreatedRevision, launch.Launch, launch.Revision, input.Actor) != nil {
		return zero, invalidReplicationProbe()
	}
	ctx, cancel := context.WithTimeout(ctx, backingchange.PostgresReplicationStandbyRemovalWindow+40*time.Second)
	defer cancel()
	return removeInterruptedPostgresReplicationStandby(ctx, input, grant, confirmClaim,
		func(ctx context.Context) (backingchange.PostgresReplicationStandbyRecoveryObservation, error) {
			return observeInterruptedPostgresStandbyRemoval(
				ctx,
				commands,
				input,
				grant.Observation.ContainerID,
				confirmClaim,
			)
		}, func(ctx context.Context, id string) error {
			result, err := runEntryCommand(ctx, commands, runner.RunCmdOpts{Name: DockerExecutable,
				Args: []string{"container", "rm", id}, Timeout: 10 * time.Second, CaptureLimitBytes: 1024})
			clear(result.Stdout)
			return err
		})
}

func observeInterruptedPostgresStandbyRemoval(ctx context.Context, commands runner.Runner,
	input PostgresReplicationStandbyInterruptionInput, heldID string, confirmClaim func(context.Context) error,
) (backingchange.PostgresReplicationStandbyRecoveryObservation, error) {
	current, err := ObserveInterruptedPostgresReplicationStandby(ctx, commands, input, confirmClaim)
	if err != nil || current.State != backingchange.PostgresReplicationStandbyAbsent || heldID == "" ||
		input.Created.ContainerID == heldID {
		return current, err
	}
	// An interrupted Create may leave no Created receipt. The held removal
	// observation still names a full ID, and a renamed helper remains present.
	confirmed, err := readInterruptedPostgresStandbyContainer(ctx, commands, input.Bridge.Standby, heldID)
	if err != nil || confirmed != (privatePostgresStandbyInspection{}) {
		return backingchange.PostgresReplicationStandbyRecoveryObservation{}, errs.WrapJoined(
			errs.KindStateConflict,
			invalidReplicationProbe(),
			err,
		)
	}
	if err := confirmClaim(ctx); err != nil {
		return backingchange.PostgresReplicationStandbyRecoveryObservation{}, err
	}
	current.ObservedAt = time.Now().UTC()
	return current, ctx.Err()
}

func removeInterruptedPostgresReplicationStandby(ctx context.Context, input PostgresReplicationStandbyInterruptionInput,
	grant backingchange.PostgresReplicationStandbyRemovalGrant, confirmClaim func(context.Context) error,
	observe func(context.Context) (backingchange.PostgresReplicationStandbyRecoveryObservation, error),
	remove func(context.Context, string) error,
) (backingchange.PostgresReplicationStandbyRemoved, error) {
	var zero backingchange.PostgresReplicationStandbyRemoved
	attempt, launch := input.Bridge.Standby.Scope.Attempt, input.Launch
	current, err := observe(ctx)
	if err != nil {
		return zero, err
	}
	var removeErr error
	if current.State != backingchange.PostgresReplicationStandbyAbsent && !grant.Replay {
		if current.Validate(
			attempt,
			input.Create,
			input.Created,
			input.CreatedRevision,
			launch.Launch,
			launch.Revision,
		) != nil ||
			!matchesInterruptedPostgresStandbyRemovalCustody(input, current, grant.Observation) ||
			current.ObservedAt.Before(grant.AdmittedAt) ||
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
		removeErr = remove(dispatch, grant.Observation.ContainerID)
		cancel()
		current, err = observe(ctx)
		if err != nil {
			return zero, errs.WrapJoined(errs.KindStateConflict, removeErr, err)
		}
	}
	removed := backingchange.PostgresReplicationStandbyRemoved{
		GrantRevision: grant.Revision,
		Actor:         input.Actor,
		Observation:   current,
	}
	if err := removed.Validate(grant, attempt, input.Create, input.Created, input.CreatedRevision,
		launch.Launch, launch.Revision, input.Actor); err != nil {
		return zero, errs.WrapJoined(errs.KindStateConflict, removeErr, err)
	}
	return removed, nil
}

func matchesInterruptedPostgresStandbyRemovalCustody(input PostgresReplicationStandbyInterruptionInput,
	current, expected backingchange.PostgresReplicationStandbyRecoveryObservation,
) bool {
	if current.State != backingchange.PostgresReplicationStandbyCreated &&
		current.State != backingchange.PostgresReplicationStandbyExited {
		return false
	}
	expected.ObservedAt = current.ObservedAt
	if current.Equal(expected) {
		return true
	}
	// Docker can return from an earlier Start after Created was attested.
	// An exact exited boot needs no Stop. A running boot keeps its custody.
	return expected.State == backingchange.PostgresReplicationStandbyCreated &&
		current.State == backingchange.PostgresReplicationStandbyExited &&
		current.AccessVolumePresent == expected.AccessVolumePresent &&
		current.ContainerID == expected.ContainerID &&
		current.CreatedAt.Equal(expected.CreatedAt) &&
		input.Launch.Revision != 0 &&
		input.StartupRevision == 0 &&
		current.StartedAt.After(input.Launch.RecordedAt) &&
		current.StartedAt.Before(input.LaunchExpiresAt)
}
