package pginstancebackup

import (
	"context"
	"errors"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/pkg/errs"
)

// StopInterruptedPostgresReplicationSeed accounts for the exact running helper
// selected by a durable stop grant. Replay only reads the same container boot.
// The helper and its stage remain in custody after a successful stop.
func (executor *Executor) StopInterruptedPostgresReplicationSeed(ctx context.Context,
	input InterruptedPostgresReplicationSeedInput, grant backingchange.PostgresReplicationSeedStopGrant,
) (result backingchange.PostgresReplicationSeedObservation, resultErr error) {
	if ctx == nil || !executor.validInterruptedReplicationSeedInput(input) ||
		grant.Validate(input.Request.Attempt, input.Admission.Launch, input.Admission.Revision, input.Actor) != nil {
		return result, invalidReplicationSeed()
	}
	ctx, cancel := context.WithTimeout(ctx, backingchange.PostgresReplicationSeedStopWindow+inspectionTime)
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
	stop := func(ctx context.Context, id string) error {
		_, err := executor.docker(
			ctx,
			10*time.Second,
			"stop interrupted seed helper",
			"container",
			"stop",
			"--time=5",
			id,
		)
		return err
	}
	return stopInterruptedPostgresReplicationSeed(ctx, input, grant, observe, stop)
}

func stopInterruptedPostgresReplicationSeed(ctx context.Context, input InterruptedPostgresReplicationSeedInput,
	grant backingchange.PostgresReplicationSeedStopGrant,
	observe func(context.Context) (backingchange.PostgresReplicationSeedObservation, error),
	stop func(context.Context, string) error,
) (backingchange.PostgresReplicationSeedObservation, error) {
	var zero backingchange.PostgresReplicationSeedObservation
	attempt, launch, revision := input.Request.Attempt, input.Admission.Launch, input.Admission.Revision
	current, err := observe(ctx)
	if err != nil {
		return zero, err
	}
	var stopErr error
	if current.State == backingchange.PostgresReplicationSeedRunning && !grant.Replay {
		if current.Validate(attempt, launch, revision) != nil ||
			!current.CreatedAt.Equal(grant.Observation.CreatedAt) ||
			!current.StartedAt.Equal(grant.Observation.StartedAt) ||
			current.ObservedAt.Before(grant.AdmittedAt) ||
			!current.ObservedAt.Before(grant.ExpiresAt) {
			return zero, invalidReplicationSeed()
		}
		stopErr, err = dispatchInterruptedPostgresReplicationSeedStop(ctx, input, grant, stop)
		if err != nil {
			return zero, err
		}
		current, err = observe(ctx)
		if err != nil {
			return zero, errs.WrapJoined(errs.KindStateConflict, stopErr, err)
		}
	}
	stopped := backingchange.PostgresReplicationSeedStopped{
		GrantRevision: grant.Revision,
		Actor:         input.Actor,
		Observation:   current,
	}
	if err := stopped.Validate(grant, attempt, launch, revision, input.Actor); err != nil {
		return zero, errs.WrapJoined(errs.KindStateConflict, stopErr, err)
	}
	return current, nil
}

func dispatchInterruptedPostgresReplicationSeedStop(ctx context.Context, input InterruptedPostgresReplicationSeedInput,
	grant backingchange.PostgresReplicationSeedStopGrant, stop func(context.Context, string) error,
) (stopErr, admissionErr error) {
	ctx, cancel := context.WithDeadline(ctx, grant.ExpiresAt)
	defer cancel()
	if err := input.ConfirmClaim(ctx, input.Request.Attempt, input.Actor); err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return stop(ctx, input.Admission.Launch.HelperContainerID), nil
}
