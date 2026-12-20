package composehelper

import (
	"context"
	"encoding/json"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/runner"
	"github.com/AlanD20/groundplane/pkg/errs"
)

// ConfirmInterruptedPostgresReplicationReplacementRestartReady attests the
// retained original and the same verified candidate with its restart disabled.
func ConfirmInterruptedPostgresReplicationReplacementRestartReady(
	ctx context.Context,
	commands runner.Runner,
	input PostgresReplicationServingCreateRecoveryInput,
	creation executionplan.PostgresReplicationServingCreateGrant,
	start executionplan.PostgresReplicationServingStartGrant,
	active executionplan.PostgresReplicationServingStarted,
	original executionplan.PostgresReplicationOriginalRetirementGrant,
	retired executionplan.PostgresReplicationOriginalRetired,
) error {
	if ctx == nil || commands == nil || !original.Replay || retired.Validate(original) != nil ||
		time.Now().Before(input.Promotion.Fence.Fence.Probe.Standby.Scope.Attempt.Deadline) {
		return invalidReplicationProbe()
	}
	physical, enabled, err := openInterruptedPostgresReplicationRetainedRuntime(
		input,
		creation,
		start,
		active,
		original.Basis,
	)
	if err != nil {
		return err
	}
	_, err = observeInterruptedPostgresReplicationRetiredHealth(
		ctx,
		commands,
		input,
		physical,
		start,
		active,
		enabled,
		original,
		retired,
		backingchange.RestartPolicy{Name: "no"},
	)
	return err
}

// RestoreInterruptedPostgresReplicationReplacementRestart admits at most one
// Docker update against the exact active candidate. Reopened grants grant only
// readback of that candidate's policy and never admit a second update.
func RestoreInterruptedPostgresReplicationReplacementRestart(ctx context.Context, commands runner.Runner,
	input PostgresReplicationServingCreateRecoveryInput, creation executionplan.PostgresReplicationServingCreateGrant,
	start executionplan.PostgresReplicationServingStartGrant, active executionplan.PostgresReplicationServingStarted,
	grant executionplan.PostgresReplicationReplacementRestartGrant,
) (executionplan.PostgresReplicationReplacementRestarted, error) {
	var zero executionplan.PostgresReplicationReplacementRestarted
	fence := input.Promotion.Fence.Fence
	attempt := fence.Probe.Standby.Scope.Attempt
	now := time.Now()
	if ctx == nil || commands == nil || fence.ConfirmClaim == nil || grant.Validate() != nil ||
		now.Before(attempt.Deadline) ||
		grant.AdmittedAt.After(now) ||
		!grant.Replay && (grant.AdmittedAt.Before(attempt.Deadline) || !now.Before(grant.ExpiresAt)) {
		return zero, invalidReplicationProbe()
	}
	physical, enabled, err := openInterruptedPostgresReplicationRetainedRuntime(
		input,
		creation,
		start,
		active,
		grant.OriginalGrant.Basis,
	)
	if err != nil {
		return zero, err
	}
	ctx, cancel := context.WithTimeout(ctx, 40*time.Second)
	defer cancel()
	observe := func(ctx context.Context, policy backingchange.RestartPolicy) (executionplan.PostgresServingObservation, error) {
		return observeInterruptedPostgresReplicationRetiredHealth(
			ctx, commands, input, physical, start, active, enabled, grant.OriginalGrant, grant.OriginalRetired, policy,
		)
	}
	id := start.Created.Candidate.ContainerID
	if grant.Replay {
		return readInterruptedPostgresReplicationReplacementRestart(
			ctx, grant,
			func(ctx context.Context) (backingchange.RestartPolicy, error) {
				return readPostgresReplicationCurrentRestartPolicy(
					ctx,
					postgresRollbackAgentRunner{Runner: commands},
					id,
				)
			},
			observe,
		)
	}
	return restorePostgresReplicationReplacementRestart(
		ctx, grant, grant.ExpiresAt, observe,
		func(ctx context.Context) error {
			if err := fence.ConfirmClaim(ctx, attempt); err != nil {
				return err
			}
			if err := ctx.Err(); err != nil {
				return err
			}
			return updatePostgresRollbackRestartPolicy(ctx, commands, id, grant.Policy)
		},
	)
}

func readInterruptedPostgresReplicationReplacementRestart(
	ctx context.Context,
	grant executionplan.PostgresReplicationReplacementRestartGrant,
	read func(context.Context) (backingchange.RestartPolicy, error),
	observe func(context.Context, backingchange.RestartPolicy) (executionplan.PostgresServingObservation, error),
) (executionplan.PostgresReplicationReplacementRestarted, error) {
	var zero executionplan.PostgresReplicationReplacementRestarted
	if !grant.Replay {
		return zero, invalidReplicationProbe()
	}
	policy, err := read(ctx)
	if err != nil {
		return zero, err
	}
	if policy != grant.Policy && policy != (backingchange.RestartPolicy{Name: "no"}) {
		return zero, invalidReplicationProbe()
	}
	health, err := observe(ctx, policy)
	if err != nil {
		return zero, err
	}
	if err := ctx.Err(); err != nil {
		return zero, err
	}
	if policy != grant.Policy {
		return zero, errs.New(
			errs.KindStateConflict,
			"The verified PostgreSQL replacement still has restart disabled. The prior policy update remains unconfirmed.",
		)
	}
	result := executionplan.PostgresReplicationReplacementRestarted{
		GrantRevision: grant.Revision,
		Serving:       health,
		Policy:        policy,
	}
	if err := result.Validate(grant); err != nil {
		return zero, err
	}
	return result, ctx.Err()
}

func readPostgresReplicationCurrentRestartPolicy(
	ctx context.Context,
	commands runner.Runner,
	id string,
) (backingchange.RestartPolicy, error) {
	var zero backingchange.RestartPolicy
	if !validReplicationDockerID(id) {
		return zero, invalidReplicationProbe()
	}
	const format = `{"ID":{{json .Id}},"Name":{{json .HostConfig.RestartPolicy.Name}},"Retries":{{json .HostConfig.RestartPolicy.MaximumRetryCount}}}`
	result, err := runEntryCommand(ctx, commands, runner.RunCmdOpts{Name: DockerExecutable,
		Args: []string{"container", "inspect", "--format", format, id}, CaptureLimitBytes: 1024})
	defer clear(result.Stdout)
	if err != nil {
		return zero, err
	}
	var observed struct {
		ID, Name string
		Retries  *int
	}
	if json.Unmarshal(result.Stdout, &observed) != nil || observed.ID != id || observed.Retries == nil {
		return zero, invalidReplicationProbe()
	}
	return backingchange.RestartPolicy{Name: observed.Name, MaximumRetryCount: *observed.Retries}, nil
}
