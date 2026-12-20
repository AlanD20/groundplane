package composehelper

import (
	"context"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/runner"
	"github.com/AlanD20/groundplane/internal/infra/docker/backingfence"
	"github.com/AlanD20/groundplane/pkg/errs"
)

// ConfirmInterruptedPostgresReplicationOriginalRetirementReady reopens the
// exact writable candidate and isolated original before a replacement grant.
func ConfirmInterruptedPostgresReplicationOriginalRetirementReady(ctx context.Context, commands runner.Runner,
	input PostgresReplicationServingCreateRecoveryInput, creation executionplan.PostgresReplicationServingCreateGrant,
	start executionplan.PostgresReplicationServingStartGrant, active executionplan.PostgresReplicationServingStarted,
	basis executionplan.PostgresReplicationOriginalRetirementBasis,
) error {
	if basis.Validate() != nil || basis.Fence != input.Promotion.Fence.Isolation ||
		basis.Serving.Candidate.Prepared != start.Created.Candidate ||
		!matchesActivatedPostgresReplicationEndpoint(basis.Serving.Candidate, active) {
		return invalidReplicationProbe()
	}
	health, err := ObserveInterruptedPostgresReplicationServingHealth(ctx, commands, input, creation, start, active)
	if err != nil {
		return err
	}
	return verifyInterruptedPostgresReplicationRetirementHealth(health, basis.Serving, basis.Serving.ObservedAt)
}

// RetireInterruptedPostgresReplicationOriginal sends one graceful stop to a
// pinned isolated original under fresh replacement authority. Any inherited
// grant reopens only a clean exit from that grant's own dispatch window.
func RetireInterruptedPostgresReplicationOriginal(ctx context.Context, commands runner.Runner,
	input PostgresReplicationServingCreateRecoveryInput, creation executionplan.PostgresReplicationServingCreateGrant,
	start executionplan.PostgresReplicationServingStartGrant, active executionplan.PostgresReplicationServingStarted,
	grant executionplan.PostgresReplicationOriginalRetirementGrant,
) (_ executionplan.PostgresReplicationOriginalRetired, resultErr error) {
	var zero executionplan.PostgresReplicationOriginalRetired
	fence := input.Promotion.Fence.Fence
	scope := fence.Probe.Standby.Scope
	now := time.Now()
	if ctx == nil || commands == nil || fence.ConfirmClaim == nil || grant.Validate() != nil ||
		now.Before(scope.Attempt.Deadline) || grant.AdmittedAt.After(now) ||
		!grant.Replay && (grant.AdmittedAt.Before(scope.Attempt.Deadline) || !now.Before(grant.ExpiresAt)) {
		return zero, invalidReplicationProbe()
	}
	physical, enabled, err := openInterruptedPostgresReplicationRetainedRuntime(
		input,
		creation,
		start,
		active,
		grant.Basis,
	)
	if err != nil {
		return zero, err
	}
	ctx, cancel := context.WithTimeout(ctx, 40*time.Second)
	defer cancel()
	executor, err := backingfence.New(scope.VolumeRoot)
	if err != nil {
		return zero, err
	}
	defer func() {
		if err := executor.Close(); err != nil {
			resultErr = errs.WrapJoined(errs.KindRequestFailed, resultErr, err)
		}
	}()
	local := postgresRollbackAgentRunner{Runner: commands}
	original := grant.Basis.Fence.Intent.Original
	return applyInterruptedPostgresReplicationOriginalRetirement(
		ctx, grant,
		func(ctx context.Context) error {
			if err := ConfirmInterruptedPostgresReplicationOriginalRetirementReady(ctx, commands, input, creation, start, active, grant.Basis); err != nil {
				return err
			}
			current, err := executor.Inspect(ctx, original.Target)
			if err != nil || current.Status != backingfence.Running || !current.RestartDisabled {
				return invalidReplicationProbe()
			}
			return fence.ConfirmClaim(ctx, scope.Attempt)
		},
		func(ctx context.Context) error {
			result, err := runEntryCommand(ctx, local, runner.RunCmdOpts{Name: DockerExecutable,
				Args: []string{
					"container",
					"kill",
					"--signal=SIGINT",
					original.Target.ContainerID,
				}, CaptureLimitBytes: 1024})
			clear(result.Stdout)
			return err
		},
		func(ctx context.Context) (executionplan.PostgresReplicationOriginalRetired, error) {
			if err := fence.ConfirmClaim(ctx, scope.Attempt); err != nil {
				return zero, err
			}
			exit, err := waitForPostgresReplicationOriginalExit(ctx, executor.Inspect, grant)
			if err != nil {
				return zero, err
			}
			observed := executionplan.PostgresReplicationOriginalRetired{
				GrantRevision: grant.Revision,
				ContainerID:   exit.ContainerID,
				Storage:       original.Storage,
				StartedAt:     exit.StartedAt.UTC(),
				FinishedAt:    exit.FinishedAt.UTC(),
				ObservedAt: time.Now().
					UTC(),
				RestartPolicy: backingchange.RestartPolicy{Name: "no"},
				ExitedCleanly: true,
			}
			if err := observed.Validate(grant); err != nil {
				return zero, err
			}
			_, err = observeInterruptedPostgresReplicationRetiredHealth(
				ctx,
				commands,
				input,
				physical,
				start,
				active,
				enabled,
				grant,
				observed,
				backingchange.RestartPolicy{Name: "no"},
			)
			if err != nil {
				return zero, err
			}
			observed.ObservedAt = time.Now().UTC()
			return observed, ctx.Err()
		},
	)
}

func applyInterruptedPostgresReplicationOriginalRetirement(
	ctx context.Context,
	grant executionplan.PostgresReplicationOriginalRetirementGrant,
	confirm func(context.Context) error,
	signal func(context.Context) error,
	read func(context.Context) (executionplan.PostgresReplicationOriginalRetired, error),
) (executionplan.PostgresReplicationOriginalRetired, error) {
	var signalErr error
	if !grant.Replay {
		dispatch, cancel := context.WithDeadline(ctx, grant.ExpiresAt)
		defer cancel()
		if err := dispatch.Err(); err != nil {
			return executionplan.PostgresReplicationOriginalRetired{}, err
		}
		if err := confirm(dispatch); err != nil {
			return executionplan.PostgresReplicationOriginalRetired{}, err
		}
		if err := dispatch.Err(); err != nil {
			return executionplan.PostgresReplicationOriginalRetired{}, err
		}
		signalErr = signal(dispatch)
	}
	observed, err := read(ctx)
	if err != nil {
		return executionplan.PostgresReplicationOriginalRetired{}, errs.WrapJoined(
			errs.KindRequestFailed,
			signalErr,
			err,
		)
	}
	return observed, nil
}

func verifyInterruptedPostgresReplicationRetirementHealth(
	current, expected executionplan.PostgresServingObservation,
	floor time.Time,
) error {
	if current.Validate() != nil || current.Candidate != expected.Candidate ||
		current.ServerVersion != expected.ServerVersion ||
		!current.PostmasterStartedAt.Equal(expected.PostmasterStartedAt) ||
		current.ObservedAt.Before(expected.ObservedAt) ||
		current.ObservedAt.Before(floor) {
		return invalidReplicationProbe()
	}
	return nil
}
