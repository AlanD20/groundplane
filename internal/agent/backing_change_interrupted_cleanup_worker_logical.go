package agent

import (
	"context"
	"time"

	"github.com/AlanD20/groundplane/internal/agent/backupruntime"
	"github.com/AlanD20/groundplane/internal/common/environmentpath"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/infra/docker/instancestage"
	"github.com/AlanD20/groundplane/internal/infra/docker/pginstancebackup"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

func (workers *executionWorkers) cleanUnacknowledgedLogicalPostgresCandidate(
	ctx context.Context,
	session *backingChangeSession,
	staging *backupruntime.Staging,
	stages *instancestage.Manager,
	postgres *pginstancebackup.RestoreExecutor,
	input executionplan.InterruptedPostgresCandidateCleanupDelivery,
	scope *agentpb.BackingChangePostgresInterruptedCandidateCleanupScope,
) (*agentpb.AgentMessage, error) {
	forward, plan := input.Forward, input.Plan
	if input.Launch != nil || input.LaunchRevision != 0 || input.RecordedAt.Before(forward.Deadline) ||
		input.Replacement != workers.identity {
		return nil, invalidInterruptedPostgresCleanup()
	}
	artifact, err := executionplan.OpenBackingInstanceRestoreCandidateArtifact(
		forward,
		plan,
		input.CandidateGrant,
		input.RestoreArtifact,
	)
	if err != nil {
		return nil, err
	}
	volumeDir, err := environmentpath.Derive(
		session.volumeRoot,
		environmentpath.Scope{ProjectKind: environmentpath.ProjectKindBacking,
			ProjectID: plan.BackingProject, EnvironmentID: plan.Environment},
	)
	if err != nil {
		return nil, err
	}
	_, sourceKey, err := executionplan.BackingInstanceRestoreStagingIdentity(
		forward.TaskID,
		forward.ID,
		plan.RecoveryPoint,
	)
	if err != nil {
		return nil, err
	}
	request := pginstancebackup.LogicalRestoreCandidateRequest{
		Plan: plan, Effect: input.CandidateGrant, GrantRevision: input.CandidateGrantRevision, Attempt: forward,
		Artifact: artifact, RuntimeInput: input.RuntimeInput, ManagedEndpoint: input.ManagedEndpoint,
		ManagedEndpointInput: input.ManagedEndpointInput,
		Stage: instancestage.Spec{TaskID: forward.TaskID, AttemptID: forward.ID, Engine: instancestage.Postgres,
			PostgresRestore: instancestage.PostgresRestoreTarget{VolumeRoot: session.volumeRoot, VolumeDir: volumeDir}},
	}
	verifyBoundary := func(ctx context.Context) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		if err := workers.ownership.Check(); err != nil {
			return err
		}
		return staging.RequireInstanceRestoreSourceReleased(forward, plan.RecoveryPoint)
	}
	if err := postgres.RetireUnacknowledgedLogicalRestoreCandidate(ctx, request, input.Replacement, stages, verifyBoundary); err != nil {
		return nil, err
	}
	proof := executionplan.InterruptedPostgresCandidateReadback{
		ForwardAttemptID: forward.ID, RecoveryPointID: plan.RecoveryPoint, CandidateGrantRevision: input.CandidateGrantRevision,
		CleanupGrantRevision: input.CleanupGrantRevision, CandidateStageVolume: request.Stage.VolumeName(), ObservedAt: time.Now().UTC(),
	}
	copy(proof.SourceRecoveryKey[:], sourceKey)
	return interruptedPostgresCleanupReport(
		scope,
		executionplan.InterruptedAdoptedPostgresReadback{InterruptedPostgresCandidateReadback: proof},
		false,
	)
}
