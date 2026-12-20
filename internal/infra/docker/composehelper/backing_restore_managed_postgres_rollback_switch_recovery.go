package composehelper

import (
	"context"
	"time"

	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/runner"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/docker/backingproxy"
)

// ObserveManagedPostgresRollbackOriginalSwitch credits a consumed switch only
// after Envoy and the exact database pair prove that it already converged.
// The replacement lease bounds observation without moving the old deadline.
func ObserveManagedPostgresRollbackOriginalSwitch(
	ctx context.Context,
	commands runner.Runner,
	input ManagedPostgresRollbackFenceInput,
	grant ManagedPostgresRollbackOriginalSwitchGrant,
	recovery executionplan.ManagedPostgresRollbackServingRecovery,
) (executionplan.ManagedPostgresRollbackSwitchObservation, error) {
	return withManagedPostgresRollbackSwitchRecovery(
		ctx,
		commands,
		input,
		grant,
		recovery,
		func(ctx context.Context, runtime managedPostgresRollbackSwitchRuntime) (executionplan.ManagedPostgresRollbackSwitchObservation, error) {
			return observeManagedPostgresRollbackSwitchRecovery(ctx, input, grant, recovery, runtime.read)
		},
	)
}

func withManagedPostgresRollbackSwitchRecovery(
	ctx context.Context,
	commands runner.Runner,
	input ManagedPostgresRollbackFenceInput,
	grant ManagedPostgresRollbackOriginalSwitchGrant,
	recovery executionplan.ManagedPostgresRollbackServingRecovery,
	recoverSwitch func(context.Context, managedPostgresRollbackSwitchRuntime) (executionplan.ManagedPostgresRollbackSwitchObservation, error),
) (executionplan.ManagedPostgresRollbackSwitchObservation, error) {
	var zero executionplan.ManagedPostgresRollbackSwitchObservation
	if ctx == nil || commands == nil || ctx.Err() != nil || input.Assignment.Switched != nil ||
		!validManagedPostgresRollbackSwitchRecovery(input, grant, recovery, time.Now()) {
		return zero, invalidManagedPostgresRollbackOriginalSwitch()
	}
	spec, err := openManagedPostgresRollbackSwitchRecovery(input, grant)
	if err != nil {
		return zero, err
	}
	ctx, cancel := context.WithDeadline(ctx, recovery.ExpiresAt)
	defer cancel()
	return withManagedPostgresRollbackOriginalSwitch(
		ctx,
		commands,
		input,
		spec,
		func(runtime managedPostgresRollbackSwitchRuntime) (executionplan.ManagedPostgresRollbackSwitchObservation, error) {
			observed, err := recoverSwitch(ctx, runtime)
			if err != nil {
				return zero, err
			}
			admission := executionplan.ManagedPostgresRollbackSwitchAdmission{
				Effect:           grant.Effect,
				Revision:         grant.Revision,
				DispatchRevision: grant.DispatchRevision,
				AdmittedAt:       grant.AdmittedAt,
				Replay:           true,
				Takeover:         grant.Takeover,
			}
			if err := executionplan.ValidateManagedPostgresRollbackSwitchRecoveryObservation(input.Attempt, input.Assignment, admission, observed); err != nil {
				return zero, err
			}
			return observed, nil
		},
	)
}

func openManagedPostgresRollbackSwitchRecovery(input ManagedPostgresRollbackFenceInput,
	grant ManagedPostgresRollbackOriginalSwitchGrant,
) (dormantPostgresSpec, error) {
	scope := grant.Takeover
	if scope == nil {
		return openManagedPostgresRollbackOriginalSwitch(input, grant)
	}
	var zero dormantPostgresSpec
	saved := input.Assignment
	revision, at := scope.AnchorRevision, scope.AnchorAt
	if revision == saved.StartedRevision {
		revision, at = scope.Recovery.Revision, scope.Recovery.AdmittedAt
	}
	if grant.Revision != revision || !managedPostgresRecoveryInstant(grant.AdmittedAt) ||
		!grant.AdmittedAt.Equal(at) || grant.DispatchRevision <= scope.Recovery.Revision {
		return zero, invalidManagedPostgresRollbackOriginalSwitch()
	}
	if err := executionplan.ValidateManagedPostgresRollbackSwitchTakeover(input.Attempt, saved, grant.Effect, *scope); err != nil {
		return zero, err
	}
	return openManagedPostgresRollbackSwitchArtifact(input, grant.OriginalArtifact)
}

func validManagedPostgresRollbackSwitchRecovery(
	input ManagedPostgresRollbackFenceInput,
	grant ManagedPostgresRollbackOriginalSwitchGrant,
	recovery executionplan.ManagedPostgresRollbackServingRecovery,
	now time.Time,
) bool {
	executor, actor := input.Attempt.Executor, recovery.Actor
	return input.Attempt.StartedAt != nil && grant.DispatchRevision > grant.Revision &&
		actor.Validate() == nil && actor.Executor == workexecution.Agent && actor.HostID == executor.HostID && actor.Generation > executor.Generation &&
		recovery.Revision > grant.DispatchRevision && managedPostgresRecoveryInstant(recovery.AdmittedAt) &&
		!recovery.AdmittedAt.Before(*input.Attempt.StartedAt) &&
		managedPostgresRecoveryInstant(recovery.ExpiresAt) && !recovery.AdmittedAt.Before(grant.AdmittedAt) &&
		(grant.Takeover == nil || !recovery.AdmittedAt.Before(grant.Takeover.Recovery.AdmittedAt)) &&
		!recovery.AdmittedAt.After(
			now,
		) && recovery.ExpiresAt.After(recovery.AdmittedAt) && now.Before(recovery.ExpiresAt)
}

func observeManagedPostgresRollbackSwitchRecovery(ctx context.Context, input ManagedPostgresRollbackFenceInput,
	grant ManagedPostgresRollbackOriginalSwitchGrant, recovery executionplan.ManagedPostgresRollbackServingRecovery,
	read managedPostgresRollbackOriginalSwitchReads,
) (executionplan.ManagedPostgresRollbackSwitchObservation, error) {
	return readManagedPostgresRollbackSwitchRecovery(ctx, input, grant, recovery, read,
		func(ctx context.Context, _ ServingPostgresRestore) (backingproxy.Receipt, error) {
			return read.reconcile(ctx)
		})
}

func readManagedPostgresRollbackSwitchRecovery(ctx context.Context, input ManagedPostgresRollbackFenceInput,
	grant ManagedPostgresRollbackOriginalSwitchGrant, recovery executionplan.ManagedPostgresRollbackServingRecovery,
	read managedPostgresRollbackOriginalSwitchReads,
	receiptFor func(context.Context, ServingPostgresRestore) (backingproxy.Receipt, error),
) (executionplan.ManagedPostgresRollbackSwitchObservation, error) {
	var zero executionplan.ManagedPostgresRollbackSwitchObservation
	sealed, err := input.Assignment.Authority.Reverse.Seal()
	if err != nil {
		return zero, err
	}
	primary, err := read.writable(ctx)
	if err != nil {
		return zero, err
	}
	if err := read.checkReplicationCleanup(ctx, false); err != nil {
		return zero, err
	}
	receipt, err := receiptFor(ctx, primary)
	if err != nil {
		return zero, err
	}
	result, err := confirmManagedPostgresRollbackOriginalSwitch(
		ctx,
		input,
		grant,
		grant.DispatchRevision,
		primary,
		receipt,
		recovery.AdmittedAt,
		recovery.ExpiresAt,
		sealed,
		read,
	)
	if err != nil {
		return zero, err
	}
	result.Recovery = recovery
	return result, nil
}
