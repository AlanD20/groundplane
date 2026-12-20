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

// RestorePostgresReplicationReplacementRestart applies the standard restart
// policy to the exact serving candidate after the source retirement commits.
// The caller independently rechecks a Managed stable proxy route.
func RestorePostgresReplicationReplacementRestart(
	ctx context.Context,
	commands runner.Runner,
	input PostgresReplicationServingCreateInput,
	start executionplan.PostgresReplicationServingStartGrant,
	running executionplan.PostgresReplicationServingStarted,
	enabled backingchange.Receipt,
	grant executionplan.PostgresReplicationReplacementRestartGrant,
) (executionplan.PostgresReplicationReplacementRestarted, error) {
	var zero executionplan.PostgresReplicationReplacementRestarted
	if ctx == nil || commands == nil || grant.Validate() != nil || grant.AdmittedAt.After(time.Now()) ||
		grant.OriginalGrant.Basis.Fence != input.Private.Isolation {
		return zero, invalidReplicationProbe()
	}
	ctx, cancel := context.WithTimeout(ctx, 40*time.Second)
	defer cancel()
	return restorePostgresReplicationReplacementRestart(
		ctx,
		grant,
		input.Private.Fence.Probe.Standby.Scope.Attempt.Deadline,
		func(ctx context.Context, policy backingchange.RestartPolicy) (executionplan.PostgresServingObservation, error) {
			retirement := postgresReplicationRetiredSource{
				grant:    grant.OriginalGrant,
				observed: grant.OriginalRetired,
				policy:   policy,
			}
			observed, err := observePostgresReplicationEndpointCandidate(
				ctx,
				commands,
				input,
				start,
				running,
				enabled,
				true,
				&retirement,
			)
			return observed.health, err
		},
		func(ctx context.Context) error {
			return updatePostgresRollbackRestartPolicy(ctx, commands, start.Created.Candidate.ContainerID, grant.Policy)
		},
	)
}

func restorePostgresReplicationReplacementRestart(
	ctx context.Context,
	grant executionplan.PostgresReplicationReplacementRestartGrant,
	attemptDeadline time.Time,
	observe func(context.Context, backingchange.RestartPolicy) (executionplan.PostgresServingObservation, error),
	update func(context.Context) error,
) (executionplan.PostgresReplicationReplacementRestarted, error) {
	var zero executionplan.PostgresReplicationReplacementRestarted
	var updateErr error
	if !grant.Replay {
		deadline := grant.ExpiresAt
		if attemptDeadline.Before(deadline) {
			deadline = attemptDeadline
		}
		dispatch, cancel := context.WithDeadline(ctx, deadline)
		defer cancel()
		before, err := observe(dispatch, backingchange.RestartPolicy{Name: "no"})
		if err != nil {
			return zero, err
		}
		// Check the pre-update process against the committed serving receipt
		// using the same evidence constraints as the final readback.
		expected := executionplan.PostgresReplicationReplacementRestarted{
			GrantRevision: grant.Revision,
			Serving:       before,
			Policy:        grant.Policy,
		}
		if err := expected.Validate(grant); err != nil {
			return zero, err
		}
		if err := dispatch.Err(); err != nil {
			return zero, err
		}
		updateErr = update(dispatch)
	}
	after, err := observe(ctx, grant.Policy)
	if err != nil {
		return zero, errs.WrapJoined(errs.KindRequestFailed, updateErr, err)
	}
	result := executionplan.PostgresReplicationReplacementRestarted{
		GrantRevision: grant.Revision,
		Serving:       after,
		Policy:        grant.Policy,
	}
	if err := result.Validate(grant); err != nil {
		return zero, errs.WrapJoined(errs.KindStateConflict, updateErr, err)
	}
	return result, ctx.Err()
}

type postgresReplicationRetiredSource struct {
	recoveryTLS *backingchange.PostgresReplicationTLSProof
	grant       executionplan.PostgresReplicationOriginalRetirementGrant
	observed    executionplan.PostgresReplicationOriginalRetired
	policy      backingchange.RestartPolicy
}

func (retirement postgresReplicationRetiredSource) confirm(ctx context.Context, commands runner.Runner,
	input PostgresReplicationServingCreateInput, pair postgresReplicationPair,
	inspect func(context.Context, backingchange.FenceTarget) (backingfence.Observation, error),
) error {
	saved := retirement.observed
	original := retirement.grant.Basis.Fence.Intent.Original
	if saved.Validate(retirement.grant) != nil || original.Target != pair.Source.Target ||
		original.Storage != backingchange.PostgresStorageIdentity(pair.Source.Data) {
		return invalidReplicationProbe()
	}
	before, err := inspect(ctx, original.Target)
	if err != nil || before.ContainerID != saved.ContainerID || before.Status != backingfence.Exited ||
		!before.RestartDisabled || before.ExitCode != 0 || !before.StartedAt.Equal(saved.StartedAt) ||
		!before.FinishedAt.Equal(saved.FinishedAt) {
		return invalidReplicationProbe()
	}
	if err := inspectRetiredPostgresReplicationTopology(ctx, commands, input, pair, retirement.grant); err != nil {
		return err
	}
	after, err := inspect(ctx, original.Target)
	if err != nil || after != before {
		return invalidReplicationProbe()
	}
	return ctx.Err()
}
