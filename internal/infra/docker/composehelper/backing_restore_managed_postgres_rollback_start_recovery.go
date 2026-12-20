package composehelper

import (
	"context"
	"time"

	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/runner"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
)

// ObserveManagedPostgresRollbackOriginalStart observes an already consumed
// Start from a replacement Agent. Its lease bounds readback only. The exact
// retained process must have started within the window authorized by its grant.
func ObserveManagedPostgresRollbackOriginalStart(
	ctx context.Context,
	commands runner.Runner,
	input ManagedPostgresRollbackFenceInput,
	originalApplied []byte,
	grant ManagedPostgresRollbackOriginalStartGrant,
	recovery executionplan.ManagedPostgresRollbackServingRecovery,
) (executionplan.ManagedPostgresRollbackStartedObservation, error) {
	var zero executionplan.ManagedPostgresRollbackStartedObservation
	if ctx == nil || commands == nil || ctx.Err() != nil ||
		!validManagedPostgresRollbackOriginalStartRecovery(input, grant, recovery, time.Now()) {
		return zero, invalidManagedPostgresRollbackOriginalStart()
	}
	spec, err := openManagedPostgresRollbackOriginalStartRecovery(input, originalApplied, grant)
	if err != nil {
		return zero, err
	}
	ctx, cancel := context.WithDeadline(ctx, recovery.ExpiresAt)
	defer cancel()
	readback, err := withManagedPostgresRollbackOriginalStart(
		ctx,
		commands,
		input,
		spec,
		recovery.ExpiresAt,
		func(effects managedPostgresRollbackOriginalStartEffects) (ManagedPostgresRollbackOriginalStartReadback, error) {
			return readManagedPostgresRollbackOriginalStarted(
				ctx,
				input,
				grant,
				recovery.AdmittedAt,
				recovery.ExpiresAt,
				effects.managedPostgresRollbackOriginalStartReads,
			)
		},
	)
	if err != nil {
		return zero, err
	}
	saved, topology := input.Assignment, readback.OriginalTopology
	observed := executionplan.ManagedPostgresRollbackStartedObservation{GrantRevision: grant.Revision,
		VerificationRevision: saved.OriginalVerificationRevision, VerificationProof: saved.OriginalVerificationProof,
		OriginalContainerID: topology.Primary.ContainerID, OriginalStartedAt: topology.Primary.StartedAt,
		OriginalEndpointID: topology.PrimaryEndpointID, OriginalStorage: topology.PrimaryStorage, Candidate: saved.Fenced.Candidate,
		Route: readback.Route, ObservedAt: readback.ObservedAt, Recovery: recovery}
	if scope := grant.Takeover; scope != nil {
		observed.Takeover, observed.GrantAdmittedAt = *scope, grant.AdmittedAt
	}
	admission := executionplan.ManagedPostgresRollbackEnableAdmission{Effect: grant.Effect, Revision: grant.Revision,
		AdmittedAt: grant.AdmittedAt, Replay: true, OriginalArtifact: originalApplied, Takeover: grant.Takeover}
	if err := executionplan.ValidateManagedPostgresRollbackStartedRecoveryObservation(input.Attempt, saved, admission, observed); err != nil {
		return zero, err
	}
	return observed, nil
}

func openManagedPostgresRollbackOriginalStartRecovery(input ManagedPostgresRollbackFenceInput, artifact []byte,
	grant ManagedPostgresRollbackOriginalStartGrant,
) (dormantPostgresSpec, error) {
	scope := grant.Takeover
	if scope == nil {
		return openManagedPostgresRollbackOriginalStart(input, artifact, grant)
	}
	var zero dormantPostgresSpec
	if grant.Revision <= scope.Recovery.Revision || !managedPostgresRecoveryInstant(grant.AdmittedAt) ||
		grant.AdmittedAt.Before(scope.Recovery.AdmittedAt) || !grant.AdmittedAt.Before(scope.Recovery.ExpiresAt) {
		return zero, invalidManagedPostgresRollbackOriginalStart()
	}
	if err := executionplan.ValidateManagedPostgresRollbackStartTakeover(input.Attempt, input.Assignment, grant.Effect, *scope); err != nil {
		return zero, err
	}
	return openManagedPostgresRollbackStartArtifact(input, artifact)
}

func validManagedPostgresRollbackOriginalStartRecovery(
	input ManagedPostgresRollbackFenceInput,
	grant ManagedPostgresRollbackOriginalStartGrant,
	recovery executionplan.ManagedPostgresRollbackServingRecovery,
	now time.Time,
) bool {
	executor, actor := input.Attempt.Executor, recovery.Actor
	return input.Attempt.StartedAt != nil && grant.Replay && actor.Validate() == nil &&
		actor.Executor == workexecution.Agent &&
		actor.HostID == executor.HostID &&
		actor.Generation > executor.Generation &&
		recovery.Revision > grant.Revision &&
		managedPostgresRecoveryInstant(recovery.AdmittedAt) &&
		managedPostgresRecoveryInstant(recovery.ExpiresAt) &&
		!recovery.AdmittedAt.Before(grant.AdmittedAt) &&
		!recovery.AdmittedAt.After(now) &&
		recovery.ExpiresAt.After(recovery.AdmittedAt) &&
		now.Before(recovery.ExpiresAt)
}
