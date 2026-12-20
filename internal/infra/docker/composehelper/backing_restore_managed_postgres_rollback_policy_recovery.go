package composehelper

import (
	"context"
	"time"

	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/runner"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
)

// ObserveManagedPostgresRollbackOriginalPolicy reopens the prior dispatch and
// verifies that its effect has already happened. Only the replacement lease
// bounds this observation. The original attempt and deadline remain intact.
func ObserveManagedPostgresRollbackOriginalPolicy(
	ctx context.Context,
	commands runner.Runner,
	input ManagedPostgresRollbackFenceInput,
	grant ManagedPostgresRollbackPolicyGrant,
	recovery executionplan.ManagedPostgresRollbackServingRecovery,
) (ManagedPostgresRollbackPolicyReadback, error) {
	var zero ManagedPostgresRollbackPolicyReadback
	if ctx == nil || commands == nil || ctx.Err() != nil ||
		!validManagedPostgresRollbackPolicyRecovery(input, grant, recovery, time.Now()) {
		return zero, invalidManagedPostgresRollbackOriginalPolicy()
	}
	admission := executionplan.ManagedPostgresRollbackServingAdmission{Effect: grant.Effect, Revision: grant.Revision,
		DispatchRevision: grant.DispatchRevision, AdmittedAt: grant.AdmittedAt, Replay: true, Before: grant.Before, Takeover: grant.Takeover}
	if err := executionplan.ValidateManagedPostgresRollbackServingBefore(input.Attempt, input.Assignment, admission, *grant.Before); err != nil {
		return zero, err
	}
	spec, err := openManagedPostgresRollbackPolicyArtifact(input, grant.OriginalArtifact)
	if err != nil {
		return zero, err
	}
	ctx, cancel := context.WithDeadline(ctx, recovery.ExpiresAt)
	defer cancel()
	return withManagedPostgresRollbackPolicyObservation(
		ctx,
		commands,
		input,
		spec,
		func(read managedPostgresRollbackPolicyEffects) (ManagedPostgresRollbackPolicyReadback, error) {
			result, err := observeManagedPostgresRollbackPolicyRecovery(ctx, input, grant, recovery, read.observe)
			if err != nil {
				return zero, err
			}
			if err := executionplan.ValidateManagedPostgresRollbackServingRecoveryObservation(input.Attempt, input.Assignment, admission, result.Observation); err != nil {
				return zero, err
			}
			return result, nil
		},
	)
}

func validManagedPostgresRollbackPolicyRecovery(
	input ManagedPostgresRollbackFenceInput,
	grant ManagedPostgresRollbackPolicyGrant,
	recovery executionplan.ManagedPostgresRollbackServingRecovery,
	now time.Time,
) bool {
	executor, actor := input.Attempt.Executor, recovery.Actor
	return input.Attempt.StartedAt != nil && grant.Before != nil && grant.DispatchRevision > grant.Revision &&
		actor.Validate() == nil && actor.Executor == workexecution.Agent && actor.HostID == executor.HostID && actor.Generation > executor.Generation &&
		recovery.Revision > grant.DispatchRevision && managedPostgresRecoveryInstant(recovery.AdmittedAt) && managedPostgresRecoveryInstant(recovery.ExpiresAt) &&
		!recovery.AdmittedAt.Before(grant.Before.ObservedAt) && !recovery.AdmittedAt.After(now) &&
		recovery.ExpiresAt.After(recovery.AdmittedAt) && now.Before(recovery.ExpiresAt)
}

func observeManagedPostgresRollbackPolicyRecovery(ctx context.Context, input ManagedPostgresRollbackFenceInput,
	grant ManagedPostgresRollbackPolicyGrant, recovery executionplan.ManagedPostgresRollbackServingRecovery,
	observe func(context.Context) (executionplan.ManagedPostgresRollbackServingReadback, error),
) (ManagedPostgresRollbackPolicyReadback, error) {
	var zero ManagedPostgresRollbackPolicyReadback
	saved, before := input.Assignment, *grant.Before
	after, err := observe(ctx)
	if err != nil {
		return zero, err
	}
	want := before
	want.Policy, want.ObservedAt = saved.Original.Primary.RestartPolicy, after.ObservedAt
	if after != want || after.ObservedAt.Before(recovery.AdmittedAt) || !after.ObservedAt.Before(recovery.ExpiresAt) ||
		ctx.Err() != nil {
		return zero, invalidManagedPostgresRollbackOriginalPolicy()
	}
	return ManagedPostgresRollbackPolicyReadback{
		Before: before,
		Observation: executionplan.ManagedPostgresRollbackServingObservation{
			GrantRevision: grant.Revision, DispatchRevision: grant.DispatchRevision, SwitchRevision: saved.SwitchRevision,
			SwitchProof: saved.SwitchProof, Readback: after, Recovery: recovery,
		},
	}, nil
}
