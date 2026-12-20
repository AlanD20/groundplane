package composehelper

import (
	"context"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/runner"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
)

// ApplyManagedPostgresRollbackPolicyTakeover can consume one fresh policy
// dispatch on an already-switched rollback. The caller authenticates the
// takeover lease and holds the local Work claim. The Controller separately
// admits and settles readback of that dispatch, including a lost Docker reply.
func ApplyManagedPostgresRollbackPolicyTakeover(
	ctx context.Context,
	commands runner.Runner,
	input ManagedPostgresRollbackFenceInput,
	artifact []byte,
	anchorRevision int64,
	anchorAt time.Time,
	recovery executionplan.ManagedPostgresRollbackServingRecovery,
	authorize AdmitManagedPostgresRollbackOriginalPolicy,
) error {
	if ctx == nil || commands == nil || authorize == nil || ctx.Err() != nil {
		return invalidManagedPostgresRollbackOriginalPolicy()
	}
	now, saved := time.Now(), input.Assignment
	actor, old := recovery.Actor, input.Attempt.Executor
	if saved.Switched == nil || saved.SwitchRevision != saved.CheckpointRevision || saved.Serving != nil ||
		actor.Validate() != nil || actor.Executor != workexecution.Agent || actor.HostID != old.HostID || actor.Generation <= old.Generation ||
		anchorRevision < saved.SwitchRevision || recovery.Revision <= anchorRevision || !managedPostgresRecoveryInstant(anchorAt) ||
		anchorAt.Before(saved.Switched.ObservedAt) || !managedPostgresRecoveryInstant(recovery.AdmittedAt) ||
		!managedPostgresRecoveryInstant(recovery.ExpiresAt) || recovery.AdmittedAt.Before(anchorAt) ||
		recovery.AdmittedAt.After(now) || !now.Before(recovery.ExpiresAt) {
		return invalidManagedPostgresRollbackOriginalPolicy()
	}
	effect, err := executionplan.ManagedPostgresRollbackServingEffect(saved)
	if err != nil {
		return err
	}
	spec, err := openManagedPostgresRollbackPolicyArtifact(input, artifact)
	if err != nil {
		return err
	}
	ctx, cancel := context.WithDeadline(ctx, recovery.ExpiresAt)
	defer cancel()
	_, err = withManagedPostgresRollbackPolicyObservation(
		ctx,
		commands,
		input,
		spec,
		func(read managedPostgresRollbackPolicyEffects) (ManagedPostgresRollbackPolicyReadback, error) {
			approved := saved.Original.Primary.RestartPolicy
			read.update = func(ctx context.Context) error {
				return updatePostgresRollbackRestartPolicy(ctx, commands, saved.Original.Primary.ContainerID, approved)
			}
			return ManagedPostgresRollbackPolicyReadback{}, applyManagedPostgresRollbackPolicyTakeover(
				ctx,
				approved,
				recovery.Revision,
				func(before executionplan.ManagedPostgresRollbackServingReadback) error {
					return executionplan.ValidateManagedPostgresRollbackPolicyTakeoverBefore(
						input.Attempt,
						saved,
						effect,
						anchorRevision,
						anchorAt,
						recovery,
						before,
					)
				},
				authorize,
				read,
			)
		},
	)
	return err
}

func applyManagedPostgresRollbackPolicyTakeover(
	ctx context.Context,
	approved backingchange.RestartPolicy,
	leaseRevision int64,
	validate func(executionplan.ManagedPostgresRollbackServingReadback) error,
	authorize AdmitManagedPostgresRollbackOriginalPolicy,
	effects managedPostgresRollbackPolicyEffects,
) error {
	before, err := effects.observe(ctx)
	if err != nil {
		return err
	}
	if err := validate(before); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	revision, fresh, err := authorize(ctx, before)
	if err != nil {
		return err
	}
	if !fresh || revision <= leaseRevision || ctx.Err() != nil {
		return invalidManagedPostgresRollbackOriginalPolicy()
	}
	policy, route, err := effects.physical(ctx)
	if err != nil {
		return err
	}
	disabled := backingchange.RestartPolicy{Name: "no"}
	if policy != disabled || route != before.Route || ctx.Err() != nil {
		return invalidManagedPostgresRollbackOriginalPolicy()
	}
	if approved == disabled {
		return nil
	}
	return effects.update(ctx)
}
