package backupruntime

import (
	"context"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/environmentpath"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/docker/instancestage"
	"github.com/AlanD20/groundplane/internal/infra/docker/pginstancebackup"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

// InterruptedPostgresLogicalCandidateAuthority contains only the original
// private launch and the authenticated replacement identity. The Controller
// must still confirm the same native guards when accepting a report.
type InterruptedPostgresLogicalCandidateAuthority struct {
	Forward                workexecution.Attempt
	Replacement            workexecution.Identity
	Plan                   backingchange.Plan
	CandidateGrant         backingchange.Effect
	CandidateGrantRevision int64
	Launch                 *agentpb.BackingChangeCandidateLaunch
	LaunchRevision         int64
	Import                 *executionplan.PostgresRecoveryObservation
	ImportRevision         int64
	RestoreArtifact        []byte
	RuntimeInput           []byte
	ManagedEndpoint        *backingchange.ManagedEndpointAuthority
	ManagedEndpointInput   workexecution.Input
}

func ObserveInterruptedPostgresLogicalCandidate(
	ctx context.Context,
	authority InterruptedPostgresLogicalCandidateAuthority,
	volumeRoot string,
	stages *instancestage.Manager,
	postgres *pginstancebackup.RestoreExecutor,
) (executionplan.InterruptedPostgresLogicalCandidateObservation, error) {
	var zero executionplan.InterruptedPostgresLogicalCandidateObservation
	if ctx == nil || stages == nil || postgres == nil || authority.ImportRevision < 0 ||
		(authority.Import == nil) != (authority.ImportRevision == 0) ||
		authority.ImportRevision != 0 && authority.ImportRevision <= authority.LaunchRevision {
		return zero, invalidInterruptedPostgresCandidate()
	}
	request, err := openInterruptedPostgresLogicalRequest(authority, volumeRoot)
	if err != nil {
		return zero, err
	}
	observed, err := postgres.ObserveInterruptedLogicalRestoreCandidate(
		ctx, request, authority.Launch, authority.LaunchRevision, authority.Replacement, stages)
	if err != nil {
		return zero, err
	}
	if authority.Import != nil {
		runtime, err := openInterruptedPostgresLogicalCandidateRuntime(authority)
		if err != nil {
			return zero, err
		}
		if executionplan.ValidatePostgresLogicalRecoveryObservation(
			*authority.Import, authority.Launch, authority.Forward, runtime, time.Now().UTC()) != nil ||
			observed.State != executionplan.InterruptedPostgresLogicalCandidateAbsent &&
				!observed.StartedAt.Equal(authority.Import.StartedAt) {
			return zero, invalidInterruptedPostgresCandidate()
		}
	}
	return observed, nil
}

func openInterruptedPostgresLogicalRequest(authority InterruptedPostgresLogicalCandidateAuthority, volumeRoot string,
) (pginstancebackup.LogicalRestoreCandidateRequest, error) {
	var zero pginstancebackup.LogicalRestoreCandidateRequest
	artifact, err := executionplan.OpenBackingInstanceRestoreCandidateArtifact(
		authority.Forward, authority.Plan, authority.CandidateGrant, authority.RestoreArtifact)
	if err != nil {
		return zero, err
	}
	volumeDir, err := environmentpath.Derive(volumeRoot,
		environmentpath.Scope{ProjectKind: environmentpath.ProjectKindBacking, ProjectID: authority.Plan.BackingProject,
			EnvironmentID: authority.Plan.Environment})
	if err != nil {
		return zero, err
	}
	return pginstancebackup.LogicalRestoreCandidateRequest{
		Plan: authority.Plan, Effect: authority.CandidateGrant, GrantRevision: authority.CandidateGrantRevision,
		Attempt: authority.Forward, Artifact: artifact, RuntimeInput: authority.RuntimeInput,
		ManagedEndpoint: authority.ManagedEndpoint, ManagedEndpointInput: authority.ManagedEndpointInput,
		Stage: instancestage.Spec{
			TaskID:          authority.Forward.TaskID,
			AttemptID:       authority.Forward.ID,
			Engine:          instancestage.Postgres,
			PostgresRestore: instancestage.PostgresRestoreTarget{VolumeRoot: volumeRoot, VolumeDir: volumeDir},
		},
	}, nil
}

func openInterruptedPostgresLogicalCandidateRuntime(authority InterruptedPostgresLogicalCandidateAuthority,
) (*agentpb.BackingInstanceRuntime, error) {
	if authority.ManagedEndpoint != nil {
		return executionplan.OpenManagedPostgresPreparation(
			authority.Plan,
			*authority.ManagedEndpoint,
			authority.ManagedEndpointInput,
			authority.Forward.Executor.HostID,
			authority.RuntimeInput,
		)
	}
	return executionplan.OpenBackingInstanceRuntime(authority.RuntimeInput, authority.Plan)
}
