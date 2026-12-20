package backupruntime

import (
	"context"
	"time"

	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/infra/docker/composehelper"
	"github.com/AlanD20/groundplane/internal/infra/docker/instancestage"
	"github.com/AlanD20/groundplane/internal/infra/docker/pginstancebackup"
)

// Logical VerifyCandidate is committed only after the importer, its stage and
// the source lease are retired. Recovery rechecks their absence around the
// independently granted removal of the exact adopted candidate.
func retireInterruptedManagedPostgresLogicalDormant(
	ctx context.Context,
	authority ManagedPostgresOriginalCandidateRetirement,
	volumeRoot string,
	staging *Staging,
	stages *instancestage.Manager,
	postgres *pginstancebackup.RestoreExecutor,
	retire func(context.Context) (composehelper.ManagedPostgresDormantCleanupReadback, error),
	matches func(composehelper.ManagedPostgresDormantCleanupReadback, time.Time) bool,
) (executionplan.InterruptedPostgresCandidateReadback, composehelper.ManagedPostgresDormantCleanupReadback, error) {
	var zero executionplan.InterruptedPostgresCandidateReadback
	var noAdopted composehelper.ManagedPostgresDormantCleanupReadback
	forward, bound := authority.Forward, authority.Bound
	private, shutdown := authority.Launch.GetPostgresLogical(), authority.Shutdown
	if ctx == nil || staging == nil || stages == nil || postgres == nil || private == nil ||
		authority.LaunchRevision <= authority.CandidateGrantRevision || authority.VerifiedRevision <= authority.LaunchRevision ||
		bound.VerifiedPostgresCandidate == nil || *bound.VerifiedPostgresCandidate != authority.Dormant ||
		bound.StartedPostgresCandidate != nil || bound.StartedPostgresDispatchRevision != 0 ||
		bound.Cutover.Receipts[0] != authority.Verified || authority.Verified.Effect != authority.CandidateGrant ||
		shutdown.ContainerID != authority.Launch.GetContainerId() || shutdown.FinishedAt.After(authority.OriginalFence.FinishedAt) {
		return zero, noAdopted, invalidInterruptedPostgresCandidate()
	}
	generation, err := executionplan.ValidateDormantPostgresCandidate(authority.Dormant, bound.Plan, bound.Runtime,
		executionplan.PostgresRecoveryObservation{ContainerID: authority.Launch.GetContainerId(),
			PayloadDevice: private.GetPayloadDevice(), DataInode: authority.Dormant.DataInode})
	if err != nil || authority.Verified.Observed != generation || authority.Verified.Proof != generation.Runtime {
		return zero, noAdopted, invalidInterruptedPostgresCandidate()
	}
	privateAuthority := InterruptedPostgresLogicalCandidateAuthority{
		Forward: forward, Replacement: authority.Replacement, Plan: bound.Plan, CandidateGrant: authority.CandidateGrant,
		CandidateGrantRevision: authority.CandidateGrantRevision, Launch: authority.Launch, LaunchRevision: authority.LaunchRevision,
		RestoreArtifact: authority.RestoreArtifact, RuntimeInput: authority.RuntimeInput,
		ManagedEndpoint: bound.ManagedEndpoint, ManagedEndpointInput: bound.ManagedEndpointInput,
	}
	request, err := openInterruptedPostgresLogicalRequest(privateAuthority, volumeRoot)
	if err != nil {
		return zero, noAdopted, err
	}
	requirePrivateAbsent := func() error {
		if err := staging.RequireInstanceRestoreSourceReleased(forward, bound.Plan.RecoveryPoint); err != nil {
			return err
		}
		return postgres.RequireRetiredManagedLogicalRestoreCandidate(
			ctx,
			request,
			authority.Launch,
			authority.LaunchRevision,
			authority.Replacement,
			stages,
		)
	}
	if err := requirePrivateAbsent(); err != nil {
		return zero, noAdopted, err
	}
	_, key, err := executionplan.BackingInstanceRestoreStagingIdentity(
		forward.TaskID,
		forward.ID,
		bound.Plan.RecoveryPoint,
	)
	if err != nil {
		return zero, noAdopted, err
	}
	adopted, err := retire(ctx)
	if err != nil {
		return zero, noAdopted, err
	}
	if !matches(adopted, time.Now().UTC()) {
		return zero, noAdopted, invalidInterruptedPostgresCandidate()
	}
	if err := requirePrivateAbsent(); err != nil {
		return zero, noAdopted, err
	}
	spec := instancestage.Spec{TaskID: forward.TaskID, AttemptID: forward.ID, Engine: instancestage.Postgres}
	proof := executionplan.InterruptedPostgresCandidateReadback{
		ForwardAttemptID: forward.ID, RecoveryPointID: bound.Plan.RecoveryPoint,
		CandidateGrantRevision: authority.CandidateGrantRevision, CleanupGrantRevision: adopted.CleanupRevision,
		RetainedContainerID: authority.Launch.GetContainerId(), CandidateStageVolume: spec.VolumeName(), ObservedAt: time.Now().UTC(),
	}
	copy(proof.SourceRecoveryKey[:], key)
	if proof.ObservedAt.Before(adopted.ObservedAt) {
		return zero, noAdopted, invalidInterruptedPostgresCandidate()
	}
	return proof, adopted, nil
}
