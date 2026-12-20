package backupruntime

import (
	"context"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/docker/instancestage"
	"github.com/AlanD20/groundplane/internal/infra/docker/pginstancebackup"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

// InterruptedPostgresCandidateAuthority is obtained through the authenticated
// replacement generation. Its owner fences the previous executor and commits
// the cleanup authorization under the exact VerifyCandidate grant. The
// authorization excludes shutdown, adoption and any predecessor fence.
type InterruptedPostgresCandidateAuthority struct {
	Forward                workexecution.Attempt
	Replacement            workexecution.Identity
	Plan                   backingchange.Plan
	CandidateGrant         backingchange.Effect
	CandidateGrantRevision int64
	CleanupGrantRevision   int64
	// A nil launch represents the Controller's guarded absence of that record.
	// A created-only sandbox can still exist and needs local retirement.
	Launch               *agentpb.BackingChangeCandidateLaunch
	RestoreArtifact      []byte
	RuntimeInput         []byte
	ManagedEndpoint      *backingchange.ManagedEndpointAuthority
	ManagedEndpointInput workexecution.Input
}

type postgresInterruptedRetirement struct {
	request    pginstancebackup.RestoreCandidateRequest
	launch     *postgresInstanceCandidateLaunch
	proof      executionplan.InterruptedPostgresCandidateReadback
	toolsImage string
}

// RetireInterruptedPostgresCandidate retires only the isolated candidate and
// attempt-owned stage. The ready staging owner must have resolved the prior
// download-source inventory. This method has no live predecessor capability.
func RetireInterruptedPostgresCandidate(
	ctx context.Context,
	authority InterruptedPostgresCandidateAuthority,
	volumeRoot string,
	staging *Staging,
	stages *instancestage.Manager,
	postgres *pginstancebackup.RestoreExecutor,
) (executionplan.InterruptedPostgresCandidateReadback, error) {
	var zero executionplan.InterruptedPostgresCandidateReadback
	if ctx == nil || staging == nil || stages == nil || postgres == nil {
		return zero, invalidInterruptedPostgresCandidate()
	}
	if _, bounded := ctx.Deadline(); !bounded || ctx.Err() != nil {
		return zero, invalidInterruptedPostgresCandidate()
	}
	selected, err := openInterruptedPostgresCandidate(authority, volumeRoot)
	if err != nil {
		return zero, err
	}
	request, launch, proof := selected.request, selected.launch, selected.proof
	request.Timeout = postgresInstanceCandidateTimeout(ctx)
	verifySource := func() error {
		return staging.RequireInstanceRestoreSourceReleased(authority.Forward, request.PointID)
	}
	if err := retireInterruptedPostgresCandidate(ctx, request, launch, verifySource, postgresCandidateRetirement{
		retireVerifier: func(ctx context.Context, request pginstancebackup.RestoreCandidateRequest) error {
			return postgres.RetireRestoreVerifier(ctx, request, selected.toolsImage)
		},
		retireUnrecorded: postgres.RetireUnacknowledgedRestoreCandidate,
		retireRecorded: func(ctx context.Context, request pginstancebackup.RestoreCandidateRequest, launch postgresInstanceCandidateLaunch) error {
			return retireRecordedInterruptedPostgresCandidate(ctx, request, launch, stages, postgres)
		},
		requireAbsent: postgres.RequireRestoreCandidateAbsent,
		removeStage:   stages.Remove,
		stageAbsent:   stages.Absent,
	}); err != nil {
		return zero, err
	}
	proof.ObservedAt = time.Now().UTC()
	return proof, nil
}

func openInterruptedPostgresCandidate(
	authority InterruptedPostgresCandidateAuthority,
	volumeRoot string,
) (postgresInterruptedRetirement, error) {
	var zero postgresInterruptedRetirement
	forward, replacement := authority.Forward, authority.Replacement
	if forward.Validate() != nil || forward.Executor.Executor != workexecution.Agent ||
		forward.Direction != workexecution.Forward ||
		forward.StartedAt == nil ||
		forward.FinishedAt != nil ||
		replacement.Validate() != nil ||
		replacement.Executor != workexecution.Agent ||
		replacement.HostID != forward.Executor.HostID ||
		replacement.Generation <= forward.Executor.Generation ||
		(authority.Plan.Mode != backingchange.Direct && authority.Plan.Mode != backingchange.Managed) ||
		authority.CandidateGrantRevision <= 0 ||
		authority.CleanupGrantRevision <= authority.CandidateGrantRevision {
		return zero, invalidInterruptedPostgresCandidate()
	}
	artifact, err := executionplan.OpenBackingInstanceRestoreCandidateArtifact(
		forward,
		authority.Plan,
		authority.CandidateGrant,
		authority.RestoreArtifact,
	)
	if err != nil {
		return zero, err
	}
	archive := artifact.GetArchive()
	if archive.GetFormat() != agentpb.BackupInstanceArchiveFormat_BACKUP_INSTANCE_ARCHIVE_FORMAT_POSTGRES_BASE_BACKUP_V1 {
		return zero, invalidInterruptedPostgresCandidate()
	}
	grant := postgresInstanceCandidateGrant{
		Plan:                 authority.Plan,
		Effect:               authority.CandidateGrant,
		GrantRevision:        authority.CandidateGrantRevision,
		Executor:             forward.Executor,
		Attempt:              forward,
		VolumeRoot:           volumeRoot,
		RuntimeInput:         authority.RuntimeInput,
		ManagedEndpoint:      authority.ManagedEndpoint,
		ManagedEndpointInput: authority.ManagedEndpointInput,
	}
	binding, request, err := openPostgresInstanceCandidateRuntime(
		grant,
		artifact.GetPointId(),
		archive.GetCatalogInventorySha256(),
	)
	if err != nil {
		return zero, err
	}
	_, key, err := executionplan.BackingInstanceRestoreStagingIdentity(forward.TaskID, forward.ID, request.PointID)
	if err != nil {
		return zero, err
	}
	proof := executionplan.InterruptedPostgresCandidateReadback{
		ForwardAttemptID:       forward.ID,
		RecoveryPointID:        request.PointID,
		CandidateGrantRevision: authority.CandidateGrantRevision,
		CleanupGrantRevision:   authority.CleanupGrantRevision,
		CandidateStageVolume:   request.Stage.VolumeName(),
	}
	copy(proof.SourceRecoveryKey[:], key)
	selected := postgresInterruptedRetirement{request: request, proof: proof, toolsImage: binding.ToolsImage}
	if authority.Launch == nil {
		return selected, nil
	}
	launch, err := openPostgresInstanceCandidateLaunch(authority.Launch, binding, request)
	if err != nil {
		return zero, err
	}
	selected.proof.RetainedContainerID = launch.Engine.ContainerID
	selected.launch = &launch
	return selected, nil
}

func invalidInterruptedPostgresCandidate() error {
	return errs.New(
		errs.KindStateConflict,
		"interrupted PostgreSQL restore cleanup requires its exact pre-fence replacement authority",
	)
}
