package pginstancebackup

import (
	"context"
	"errors"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/pkg/errs"
)

// RemoveInterruptedPostgresReplicationSeed removes only the admitted helper
// after its authorized custody is confirmed and the helper is not running. Its
// stage remains pinned while the Agent attests the helper's absence.
func (executor *Executor) RemoveInterruptedPostgresReplicationSeed(ctx context.Context,
	input InterruptedPostgresReplicationSeedInput, grant backingchange.PostgresReplicationAdmittedSeedRemovalGrant,
) (result backingchange.PostgresReplicationSeedObservation, resultErr error) {
	if ctx == nil || !executor.validInterruptedReplicationSeedInput(input) ||
		grant.Validate(input.Request.Attempt, input.Admission.Launch, input.Admission.Revision, input.Actor) != nil {
		return result, invalidReplicationSeed()
	}
	ctx, cancel := context.WithTimeout(ctx, backingchange.PostgresReplicationAdmittedSeedRemovalWindow+inspectionTime)
	defer cancel()
	if err := input.ConfirmClaim(ctx, input.Request.Attempt, input.Actor); err != nil {
		return result, err
	}
	stage, err := openReplicationSeedHelperRetirementStage(ctx, input.Request.Stage)
	if err != nil {
		return result, err
	}
	defer func() { resultErr = errors.Join(resultErr, stage.Close()) }()
	observe := func(ctx context.Context) (backingchange.PostgresReplicationSeedObservation, error) {
		ctx, cancel := context.WithTimeout(ctx, inspectionTime)
		defer cancel()
		return executor.observeInterruptedSeedWithStage(ctx, input, stage)
	}
	remove := func(ctx context.Context, id string) error {
		_, err := executor.docker(ctx, cleanupTime, "remove interrupted seed helper", "container", "rm", id)
		return err
	}
	return removeInterruptedPostgresReplicationSeed(ctx, input, grant, observe, remove)
}

func removeInterruptedPostgresReplicationSeed(ctx context.Context, input InterruptedPostgresReplicationSeedInput,
	grant backingchange.PostgresReplicationAdmittedSeedRemovalGrant,
	observe func(context.Context) (backingchange.PostgresReplicationSeedObservation, error),
	remove func(context.Context, string) error,
) (backingchange.PostgresReplicationSeedObservation, error) {
	var zero backingchange.PostgresReplicationSeedObservation
	attempt, launch, revision := input.Request.Attempt, input.Admission.Launch, input.Admission.Revision
	current, err := observe(ctx)
	if err != nil {
		return zero, err
	}
	var removeErr error
	if current.State != backingchange.PostgresReplicationSeedAbsent && !grant.Replay {
		expected := grant.Observation
		expected.ObservedAt = current.ObservedAt
		// A delayed Start can finish between the recorded Created result and
		// this inspection. The stage must still be inspected separately.
		delayedExit := expected.State == backingchange.PostgresReplicationSeedCreated &&
			current.State == backingchange.PostgresReplicationSeedExited && current.CreatedAt.Equal(expected.CreatedAt) &&
			current.StartedAt.After(input.Admission.RecordedAt)
		if (current.State != backingchange.PostgresReplicationSeedCreated && current.State != backingchange.PostgresReplicationSeedExited) ||
			current.Validate(attempt, launch, revision) != nil ||
			!(current.Equal(expected) || delayedExit) ||
			current.ObservedAt.Before(grant.AdmittedAt) ||
			!current.ObservedAt.Before(grant.ExpiresAt) {
			return zero, invalidReplicationSeed()
		}
		dispatch, cancel := context.WithDeadline(ctx, grant.ExpiresAt)
		if err := input.ConfirmClaim(dispatch, attempt, input.Actor); err != nil {
			cancel()
			return zero, err
		}
		if err := dispatch.Err(); err != nil {
			cancel()
			return zero, err
		}
		removeErr = remove(dispatch, launch.HelperContainerID)
		cancel()
		current, err = observe(ctx)
		if err != nil {
			return zero, errs.WrapJoined(errs.KindStateConflict, removeErr, err)
		}
	}
	removed := backingchange.PostgresReplicationAdmittedSeedRemoved{
		GrantRevision: grant.Revision,
		Actor:         input.Actor,
		Observation:   current,
	}
	if err := removed.Validate(grant, attempt, launch, revision, input.Actor); err != nil {
		return zero, errs.WrapJoined(errs.KindStateConflict, removeErr, err)
	}
	return current, nil
}
