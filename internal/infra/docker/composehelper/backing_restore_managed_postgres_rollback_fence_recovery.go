package composehelper

import (
	"context"
	"time"

	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/runner"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/docker/backingfence"
)

// ObserveManagedPostgresRollbackFence verifies an already consumed shutdown
// using the replacement Agent's observation lease. The caller authenticates its
// two fence admissions and holds the local Work claim. The stopped generation
// must belong to the window in which shutdown was authorized.
func ObserveManagedPostgresRollbackFence(
	ctx context.Context,
	commands runner.Runner,
	input ManagedPostgresRollbackFenceInput,
	grant ManagedPostgresRollbackFenceGrant,
	scope executionplan.ManagedPostgresRollbackFencedRecoveryScope,
) (executionplan.ManagedPostgresRollbackFencedObservation, error) {
	var zero executionplan.ManagedPostgresRollbackFencedObservation
	if ctx == nil || commands == nil || ctx.Err() != nil ||
		!validManagedPostgresRollbackFenceRecovery(input, grant, scope, time.Now()) {
		return zero, invalidManagedPostgresRollbackFence()
	}
	preflight, err := openManagedPostgresRollbackFence(input, grant)
	if err != nil {
		return zero, err
	}
	admission := executionplan.ManagedPostgresRollbackFenceAdmission{
		Effect:     grant.Effect,
		Revision:   grant.Revision,
		AdmittedAt: grant.AdmittedAt,
		Replay:     true,
	}
	if scope.Takeover != (executionplan.ManagedPostgresRollbackShutdownTakeoverScope{}) {
		if err := executionplan.ValidateManagedPostgresRollbackShutdownTakeover(input.Attempt, input.Assignment, admission, scope.Takeover); err != nil {
			return zero, err
		}
	}
	ctx, cancel := context.WithDeadline(ctx, scope.Recovery.ExpiresAt)
	defer cancel()
	readback, err := withManagedPostgresRollbackFence(
		ctx,
		commands,
		input,
		func(_ *backingfence.Executor, read managedPostgresRollbackFenceReads) (ManagedPostgresRollbackFenceReadback, error) {
			return observeManagedPostgresRollbackFenceRecovery(ctx, input, grant, scope, preflight, read)
		},
	)
	if err != nil {
		return zero, err
	}
	pair := readback.PostgresRollbackFencedPair
	observed := executionplan.ManagedPostgresRollbackFencedObservation{
		GrantRevision: readback.GrantRevision, PreflightEvidence: readback.PreflightEvidence,
		Original: input.Assignment.OriginalFence, Candidate: executionplan.PostgresRollbackFencedRuntime{
			ContainerID: pair.Candidate.ContainerID, StartedAt: pair.Candidate.StartedAt.UTC(),
			FinishedAt: pair.Candidate.FinishedAt.UTC(), Storage: pair.CandidateData,
		},
		Route: readback.Route, ConfigSHA256: readback.ConfigSHA256, ObservedAt: readback.ObservedAt,
		Recovery: scope.Recovery, PreflightRevision: scope.PreflightRevision, DisabledRevision: scope.DisabledRevision,
		ShutdownRevision: scope.ShutdownRevision, ShutdownAdmittedAt: scope.ShutdownAdmittedAt, Takeover: scope.Takeover,
	}
	if err := executionplan.ValidateManagedPostgresRollbackFencedRecoveryObservation(input.Attempt, input.Assignment, admission, observed); err != nil {
		return zero, err
	}
	return observed, nil
}

func validManagedPostgresRollbackFenceRecovery(
	input ManagedPostgresRollbackFenceInput,
	grant ManagedPostgresRollbackFenceGrant,
	scope executionplan.ManagedPostgresRollbackFencedRecoveryScope,
	now time.Time,
) bool {
	recovery, attempt, saved := scope.Recovery, input.Attempt, input.Assignment
	actor := recovery.Actor
	return grant.Replay && saved.CheckpointRevision == 0 && saved.Fenced == nil && saved.Preflight != nil &&
		attempt.StartedAt != nil && scope.PreflightRevision == saved.PreflightRevision && scope.PreflightRevision > 0 &&
		scope.GrantRevision == grant.Revision && grant.Revision > scope.PreflightRevision &&
		scope.DisabledRevision > scope.GrantRevision && scope.ShutdownRevision > scope.DisabledRevision && recovery.Revision > scope.ShutdownRevision &&
		managedPostgresRecoveryInstant(
			scope.ShutdownAdmittedAt,
		) && !scope.ShutdownAdmittedAt.Before(grant.AdmittedAt) &&
		validManagedPostgresRollbackShutdownWindow(input, scope) &&
		actor.Validate() == nil && actor.Executor == workexecution.Agent && actor.HostID == attempt.Executor.HostID &&
		actor.Generation > attempt.Executor.Generation && managedPostgresRecoveryInstant(recovery.AdmittedAt) &&
		managedPostgresRecoveryInstant(recovery.ExpiresAt) && !recovery.AdmittedAt.Before(scope.ShutdownAdmittedAt) &&
		!recovery.AdmittedAt.After(
			now,
		) && recovery.ExpiresAt.After(recovery.AdmittedAt) && now.Before(recovery.ExpiresAt)
}

func validManagedPostgresRollbackShutdownWindow(input ManagedPostgresRollbackFenceInput,
	scope executionplan.ManagedPostgresRollbackFencedRecoveryScope,
) bool {
	if scope.Takeover == (executionplan.ManagedPostgresRollbackShutdownTakeoverScope{}) {
		return scope.ShutdownAdmittedAt.Before(input.Attempt.Deadline)
	}
	takeover := scope.Takeover
	return takeover.PreflightRevision == scope.PreflightRevision && takeover.GrantRevision == scope.GrantRevision &&
		takeover.DisabledRevision == scope.DisabledRevision && scope.ShutdownRevision > takeover.Recovery.Revision &&
		(scope.Recovery.Actor == takeover.Recovery.Actor || scope.Recovery.Actor.Generation > takeover.Recovery.Actor.Generation) &&
		!scope.ShutdownAdmittedAt.Before(
			takeover.Recovery.AdmittedAt,
		) && scope.ShutdownAdmittedAt.Before(takeover.Recovery.ExpiresAt)
}

func observeManagedPostgresRollbackFenceRecovery(
	ctx context.Context,
	input ManagedPostgresRollbackFenceInput,
	grant ManagedPostgresRollbackFenceGrant,
	scope executionplan.ManagedPostgresRollbackFencedRecoveryScope,
	preflight workexecution.Input,
	read managedPostgresRollbackFenceReads,
) (ManagedPostgresRollbackFenceReadback, error) {
	var zero ManagedPostgresRollbackFenceReadback
	pair, err := read.inspect(ctx)
	if err != nil {
		return zero, err
	}
	if !matchesManagedPostgresRollbackFencePair(input.Assignment, pair) {
		return zero, invalidManagedPostgresRollbackFence()
	}
	shutdownUntil := input.Attempt.Deadline
	if scope.Takeover != (executionplan.ManagedPostgresRollbackShutdownTakeoverScope{}) {
		shutdownUntil = scope.Takeover.Recovery.ExpiresAt
	}
	return confirmManagedPostgresRollbackFenced(
		ctx,
		input,
		grant,
		preflight,
		pair.Candidate,
		scope.ShutdownAdmittedAt,
		shutdownUntil,
		scope.Recovery.AdmittedAt,
		scope.Recovery.ExpiresAt,
		read,
	)
}
