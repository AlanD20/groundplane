package composehelper

import (
	"context"
	"time"

	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/runner"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
)

// ObserveManagedPostgresRollbackOriginal verifies the retained original and
// fenced replacement under a newer same-host Agent's readback lease. The
// caller authenticates the lease and holds the local Work claim.
func ObserveManagedPostgresRollbackOriginal(
	ctx context.Context,
	commands runner.Runner,
	input ManagedPostgresRollbackFenceInput,
	artifact []byte,
	recovery executionplan.ManagedPostgresRollbackServingRecovery,
) (executionplan.ManagedPostgresRollbackOriginalObservation, error) {
	var zero executionplan.ManagedPostgresRollbackOriginalObservation
	if ctx == nil || commands == nil || ctx.Err() != nil ||
		!validManagedPostgresRollbackOriginalRecovery(input, recovery, time.Now()) {
		return zero, invalidManagedPostgresRollbackOriginal()
	}
	readback, err := readManagedPostgresRollbackOriginalHost(ctx, commands, input, artifact, recovery.ExpiresAt)
	if err != nil {
		return zero, err
	}
	observed := executionplan.ManagedPostgresRollbackOriginalObservation{
		FenceRevision: readback.FenceRevision, FenceProof: readback.FenceProof,
		OriginalImageID: readback.OriginalImageID, OriginalArtifactSHA256: readback.OriginalArtifactSHA256,
		Route: readback.Route, ObservedAt: readback.ObservedAt, Recovery: recovery,
	}
	if err := executionplan.ValidateManagedPostgresRollbackOriginalRecoveryObservation(input.Attempt, input.Assignment, observed); err != nil {
		return zero, err
	}
	return observed, nil
}

func validManagedPostgresRollbackOriginalRecovery(input ManagedPostgresRollbackFenceInput,
	recovery executionplan.ManagedPostgresRollbackServingRecovery, now time.Time,
) bool {
	saved, attempt := input.Assignment, input.Attempt
	actor := recovery.Actor
	return saved.Fenced != nil && saved.FenceRevision == saved.CheckpointRevision &&
		saved.FenceRevision > saved.Fenced.GrantRevision &&
		saved.OriginalVerified == nil &&
		saved.Started == nil &&
		attempt.StartedAt != nil &&
		actor.Validate() == nil &&
		actor.Executor == workexecution.Agent &&
		actor.HostID == attempt.Executor.HostID &&
		actor.Generation > attempt.Executor.Generation &&
		recovery.Revision > saved.FenceRevision &&
		managedPostgresRecoveryInstant(recovery.AdmittedAt) &&
		managedPostgresRecoveryInstant(recovery.ExpiresAt) &&
		!recovery.AdmittedAt.Before(saved.Fenced.ObservedAt) &&
		!recovery.AdmittedAt.After(now) &&
		recovery.ExpiresAt.After(recovery.AdmittedAt) &&
		now.Before(recovery.ExpiresAt)
}
