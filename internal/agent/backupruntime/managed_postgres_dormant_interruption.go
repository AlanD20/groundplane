package backupruntime

import (
	"context"
	"crypto/sha256"
	"errors"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/docker/backingfence"
	"github.com/AlanD20/groundplane/internal/infra/docker/composehelper"
	"github.com/AlanD20/groundplane/internal/infra/docker/instancestage"
	"github.com/AlanD20/groundplane/internal/infra/docker/pginstancebackup"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

// RetireInterruptedManagedPostgresDormant accepts the replacement's exact
// pre-fence cleanup delivery. The host callback owns adopted runtime removal.
// This function owns only the old attempt's private PostgreSQL helper and stage.
func RetireInterruptedManagedPostgresDormant(
	ctx context.Context,
	authority executionplan.InterruptedAdoptedPostgresCleanupDelivery,
	volumeRoot string,
	staging *Staging,
	stages *instancestage.Manager,
	postgres *pginstancebackup.RestoreExecutor,
	retire func(context.Context, composehelper.ManagedPostgresDormantCleanupInput) (composehelper.ManagedPostgresDormantCleanupReadback, error),
) (executionplan.InterruptedAdoptedPostgresReadback, error) {
	if retire == nil {
		return executionplan.InterruptedAdoptedPostgresReadback{}, invalidInterruptedPostgresCandidate()
	}
	private, adopted, err := retireInterruptedManagedPostgresPrivateStage(
		ctx,
		authority,
		volumeRoot,
		0,
		staging,
		stages,
		postgres,
		func(ctx context.Context) (composehelper.ManagedPostgresDormantCleanupReadback, error) {
			return retire(ctx, composehelper.ManagedPostgresDormantCleanupInput{Bound: authority.Bound,
				Forward: authority.Forward, Replacement: authority.Replacement, VerifiedRevision: authority.VerifiedRevision,
				RuntimeInput: authority.RuntimeInput, VolumeRoot: volumeRoot})
		},
		func(adopted composehelper.ManagedPostgresDormantCleanupReadback, at time.Time) bool {
			return matchesInterruptedManagedPostgresDormantReadback(authority, adopted, at)
		},
	)
	if err != nil {
		return executionplan.InterruptedAdoptedPostgresReadback{}, err
	}
	candidate := adopted.Candidate
	return executionplan.InterruptedAdoptedPostgresReadback{InterruptedPostgresCandidateReadback: private,
		Adopted: executionplan.DormantPostgresRetirementReadback{ForwardAttemptID: authority.Forward.ID,
			VerifiedRevision: adopted.VerifiedRevision, CleanupRevision: adopted.CleanupRevision, ContainerID: candidate.ContainerID,
			VolumeID: candidate.DataVolumeID, DockerName: candidate.DataDockerName, Device: candidate.DataDevice, Inode: candidate.DataInode,
			ObservedAt: adopted.ObservedAt}}, nil
}

func retireInterruptedManagedPostgresPrivateStage(
	ctx context.Context,
	authority executionplan.InterruptedAdoptedPostgresCleanupDelivery,
	volumeRoot string,
	phaseRevision int64,
	staging *Staging,
	stages *instancestage.Manager,
	postgres *pginstancebackup.RestoreExecutor,
	retire func(context.Context) (composehelper.ManagedPostgresDormantCleanupReadback, error),
	matches func(composehelper.ManagedPostgresDormantCleanupReadback, time.Time) bool,
) (_ executionplan.InterruptedPostgresCandidateReadback, _ composehelper.ManagedPostgresDormantCleanupReadback, resultErr error) {
	var zero executionplan.InterruptedPostgresCandidateReadback
	var noAdopted composehelper.ManagedPostgresDormantCleanupReadback
	if ctx == nil || staging == nil || stages == nil || postgres == nil {
		return zero, noAdopted, invalidInterruptedPostgresCandidate()
	}
	if _, bounded := ctx.Deadline(); !bounded || ctx.Err() != nil {
		return zero, noAdopted, invalidInterruptedPostgresCandidate()
	}
	selected, err := openInterruptedManagedPostgresDormant(authority, volumeRoot, phaseRevision)
	if err != nil {
		return zero, noAdopted, err
	}
	request := selected.request
	request.Timeout = postgresInstanceCandidateTimeout(ctx)
	launch := *selected.launch
	verifySource := func() error { return staging.RequireInstanceRestoreSourceReleased(authority.Forward, request.PointID) }
	if err := verifySource(); err != nil {
		return zero, noAdopted, err
	}
	openStage := func() (instancestage.PostgresRestoreRecovery, error) {
		return stages.OpenPostgresRestoreRecovery(
			ctx,
			request.Stage,
			launch.Storage.Device,
			launch.Storage.PayloadInode,
		)
	}
	opened, err := openStage()
	if err != nil {
		return zero, noAdopted, err
	}
	defer func() {
		if opened.Stage != nil {
			resultErr = errors.Join(resultErr, opened.Stage.Close())
		}
	}()
	if err := verifyInterruptedManagedPostgresPrivateStage(ctx, request, opened); err != nil {
		return zero, noAdopted, err
	}
	shutdown := authority.Shutdown
	verifyPrivateHelpersAbsent := func() error {
		return errors.Join(postgres.RequireRestoreVerifierAbsent(ctx, request),
			postgres.RequireRestoreCandidateAbsent(ctx, request, launch.Engine.ContainerID))
	}
	if opened.VolumePresent {
		if err := postgres.RequireStoppedOrRetiredRestorePrivateCandidate(ctx, request, launch.Engine, shutdown.StartedAt, shutdown.FinishedAt); err != nil {
			return zero, noAdopted, err
		}
	} else if err := verifyPrivateHelpersAbsent(); err != nil {
		return zero, noAdopted, err
	}
	adopted, err := retire(ctx)
	if err != nil {
		return zero, noAdopted, err
	}
	if !matches(adopted, time.Now().UTC()) {
		return zero, noAdopted, invalidInterruptedPostgresCandidate()
	}
	if err := errors.Join(verifySource(), verifyInterruptedManagedPostgresPrivateStage(ctx, request, opened)); err != nil {
		return zero, noAdopted, err
	}
	if opened.VolumePresent {
		if err := postgres.RetireRestoreVerifier(ctx, request, selected.toolsImage); err != nil {
			return zero, noAdopted, err
		}
		if err := postgres.RetireAdoptedRestorePrivateCandidate(ctx, request, launch.Engine, shutdown.StartedAt, shutdown.FinishedAt); err != nil {
			return zero, noAdopted, err
		}
	}
	if err := verifyPrivateHelpersAbsent(); err != nil {
		return zero, noAdopted, err
	}
	if opened.Stage != nil {
		if err := verifyInterruptedManagedPostgresPrivateStage(ctx, request, opened); err != nil {
			return zero, noAdopted, err
		}
		if err := stages.RemovePostgresRestoreRecovery(ctx, opened); err != nil {
			return zero, noAdopted, err
		}
		err := opened.Stage.Close()
		opened.Stage = nil
		if err != nil {
			return zero, noAdopted, err
		}
	}
	remaining, err := openStage()
	if err != nil {
		return zero, noAdopted, err
	}
	if remaining.Stage != nil {
		return zero, noAdopted, errors.Join(invalidInterruptedPostgresCandidate(), remaining.Stage.Close())
	}
	if remaining.VolumePresent {
		return zero, noAdopted, invalidInterruptedPostgresCandidate()
	}
	if err := errors.Join(verifySource(), verifyPrivateHelpersAbsent(), ctx.Err()); err != nil {
		return zero, noAdopted, err
	}
	selected.proof.CleanupGrantRevision = adopted.CleanupRevision
	selected.proof.ObservedAt = time.Now().UTC()
	if selected.proof.ObservedAt.Before(adopted.ObservedAt) {
		return zero, noAdopted, invalidInterruptedPostgresCandidate()
	}
	return selected.proof, adopted, nil
}

func openInterruptedManagedPostgresDormant(authority executionplan.InterruptedAdoptedPostgresCleanupDelivery,
	volumeRoot string, phaseRevision int64,
) (postgresInterruptedRetirement, error) {
	var zero postgresInterruptedRetirement
	old, replacement, plan, bound := authority.Forward, authority.Replacement, authority.Plan, authority.Bound
	if old.Validate() != nil || old.Executor.Executor != workexecution.Agent ||
		old.Direction != workexecution.Forward ||
		old.StartedAt == nil ||
		old.FinishedAt != nil ||
		replacement.Validate() != nil ||
		replacement.Executor != workexecution.Agent ||
		replacement.HostID != old.Executor.HostID ||
		replacement.Generation <= old.Executor.Generation ||
		plan.Mode != backingchange.Managed ||
		plan.Operation != backingchange.RestoreInstance ||
		authority.CandidateGrantRevision <= 0 ||
		authority.LaunchRevision <= authority.CandidateGrantRevision ||
		authority.VerifiedRevision <= authority.LaunchRevision ||
		authority.Launch == nil ||
		bound.ManagedEndpoint == nil ||
		bound.ManagedPostgresPriorTopology() == nil ||
		authority.ManagedEndpoint == nil ||
		*authority.ManagedEndpoint != *bound.ManagedEndpoint ||
		authority.ManagedInput != bound.ManagedEndpointInput ||
		!workexecution.SameAssignment(bound.Attempt, old) ||
		bound.Cutover.Plan != old.Input ||
		bound.Cutover.Validate(plan) != nil ||
		len(bound.Cutover.Receipts) == 0 ||
		bound.Cutover.Receipts[0] != authority.Verified ||
		authority.Verified.Effect != authority.CandidateGrant ||
		bound.VerifiedPostgresCandidate == nil ||
		*bound.VerifiedPostgresCandidate != authority.Dormant ||
		bound.StartedPostgresCandidate != nil ||
		bound.StartedPostgresDispatchRevision != 0 {
		return zero, invalidInterruptedPostgresCandidate()
	}
	if phaseRevision == 0 {
		if len(bound.Cutover.Receipts) != 1 || bound.Cutover.Pending != nil || bound.PendingGrantRevision != 0 ||
			authority.CleanupGrantRevision <= authority.VerifiedRevision {
			return zero, invalidInterruptedPostgresCandidate()
		}
	} else if phaseRevision <= authority.VerifiedRevision ||
		authority.CleanupGrantRevision != 0 && authority.CleanupGrantRevision <= phaseRevision {
		return zero, invalidInterruptedPostgresCandidate()
	}
	boundPlan, err := bound.Plan.Reference()
	if err != nil || boundPlan != old.Input {
		return zero, invalidInterruptedPostgresCandidate()
	}
	prior, err := executionplan.OpenManagedPostgresRestorePrior(
		authority.PriorRuntime,
		authority.PriorAbsence,
		plan,
		*bound.ManagedEndpoint,
		bound.Runtime.GetCompose().GetAuthorizedVolumeDir(),
	)
	if err != nil || prior.Topology != *bound.ManagedPostgresPriorTopology() ||
		(prior.Absence == nil) != (bound.ManagedPredecessorAbsence == nil) ||
		authority.Dormant.ContainerID == prior.Topology.Primary.ContainerID ||
		(backingchange.PostgresStorageIdentity{Device: authority.Dormant.DataDevice, Inode: authority.Dormant.DataInode}) == prior.Topology.PrimaryStorage {
		return zero, invalidInterruptedPostgresCandidate()
	}
	artifact, err := executionplan.OpenBackingInstanceRestoreCandidateArtifact(
		old,
		plan,
		authority.CandidateGrant,
		authority.RestoreArtifact,
	)
	if err != nil ||
		artifact.GetArchive().
			GetFormat() !=
			agentpb.BackupInstanceArchiveFormat_BACKUP_INSTANCE_ARCHIVE_FORMAT_POSTGRES_BASE_BACKUP_V1 {
		return zero, invalidInterruptedPostgresCandidate()
	}
	grant := postgresInstanceCandidateGrant{
		Plan:                 plan,
		Effect:               authority.CandidateGrant,
		GrantRevision:        authority.CandidateGrantRevision,
		Executor:             old.Executor,
		Attempt:              old,
		VolumeRoot:           volumeRoot,
		RuntimeInput:         authority.RuntimeInput,
		ManagedEndpoint:      bound.ManagedEndpoint,
		ManagedEndpointInput: bound.ManagedEndpointInput,
	}
	binding, request, err := openPostgresInstanceCandidateRuntime(
		grant,
		artifact.GetPointId(),
		artifact.GetArchive().GetCatalogInventorySha256(),
	)
	if err != nil {
		return zero, err
	}
	launch, err := openPostgresInstanceCandidateLaunch(authority.Launch, binding, request)
	if err != nil {
		return zero, err
	}
	if !matchesInterruptedManagedPostgresDormantLaunch(authority, launch) {
		return zero, invalidInterruptedPostgresCandidate()
	}
	_, key, err := executionplan.BackingInstanceRestoreStagingIdentity(old.TaskID, old.ID, request.PointID)
	if err != nil {
		return zero, err
	}
	proof := executionplan.InterruptedPostgresCandidateReadback{
		ForwardAttemptID:       old.ID,
		RecoveryPointID:        request.PointID,
		CandidateGrantRevision: authority.CandidateGrantRevision,
		CleanupGrantRevision:   authority.CleanupGrantRevision,
		CandidateStageVolume:   request.Stage.VolumeName(),
		RetainedContainerID:    launch.Engine.ContainerID,
	}
	copy(proof.SourceRecoveryKey[:], key)
	return postgresInterruptedRetirement{
		request:    request,
		launch:     &launch,
		proof:      proof,
		toolsImage: binding.ToolsImage,
	}, nil
}

func matchesInterruptedManagedPostgresDormantLaunch(authority executionplan.InterruptedAdoptedPostgresCleanupDelivery,
	launch postgresInstanceCandidateLaunch,
) bool {
	shutdown := authority.Shutdown
	generation, err := executionplan.ValidateDormantPostgresCandidate(
		authority.Dormant,
		authority.Plan,
		authority.Bound.Runtime,
		executionplan.PostgresRecoveryObservation{ContainerID: launch.Engine.ContainerID,
			PayloadDevice: launch.Storage.Device, DataInode: launch.Storage.DataInode},
	)
	return err == nil && authority.Verified.Observed == generation && authority.Verified.Proof == generation.Runtime &&
		shutdown.ContainerID == launch.Engine.ContainerID && !shutdown.StartedAt.Before(*authority.Forward.StartedAt) &&
		shutdown.FinishedAt.After(shutdown.StartedAt) && shutdown.FinishedAt.Before(authority.Forward.Deadline) &&
		!shutdown.FinishedAt.After(authority.RecordedAt) && shutdown.ControlSHA256 != ([sha256.Size]byte{})
}

func verifyInterruptedManagedPostgresPrivateStage(ctx context.Context, request pginstancebackup.RestoreCandidateRequest,
	opened instancestage.PostgresRestoreRecovery,
) error {
	if opened.Spec != request.Stage || opened.VolumePresent && (!opened.PayloadPresent || opened.Stage == nil) {
		return invalidInterruptedPostgresCandidate()
	}
	if opened.PayloadPresent {
		return pginstancebackup.RequireAdoptedRestoreSourceMoved(ctx, opened.Stage)
	}
	return ctx.Err()
}

func matchesInterruptedManagedPostgresDormantReadback(authority executionplan.InterruptedAdoptedPostgresCleanupDelivery,
	readback composehelper.ManagedPostgresDormantCleanupReadback, now time.Time,
) bool {
	prior := authority.Bound.ManagedPostgresPriorTopology()
	if authority.Bound.ManagedPredecessorAbsence != nil {
		return matchesManagedPostgresAdoptedAbsence(authority, readback, now) && readback.FenceRevision == 0 &&
			readback.PhaseRevision == 0 && readback.CleanupRevision == authority.CleanupGrantRevision &&
			readback.Original.Status == backingfence.Absent && readback.Original.StartedAt.IsZero()
	}
	return matchesManagedPostgresAdoptedAbsence(authority, readback, now) && readback.FenceRevision == 0 &&
		readback.PhaseRevision == 0 &&
		readback.CleanupRevision == authority.CleanupGrantRevision &&
		readback.Original.Status == backingfence.Running &&
		readback.Original.RestartDisabled == (prior.Primary.RestartPolicy.Name == "no")
}

func matchesManagedPostgresAdoptedAbsence(authority executionplan.InterruptedAdoptedPostgresCleanupDelivery,
	readback composehelper.ManagedPostgresDormantCleanupReadback, now time.Time,
) bool {
	prior := authority.Bound.ManagedPostgresPriorTopology()
	startMatches := prior != nil && readback.Original.StartedAt.Equal(prior.Primary.StartedAt)
	if authority.Bound.ManagedPredecessorAbsence != nil {
		startMatches = readback.Original.StartedAt.IsZero()
	}
	return prior != nil && readback.CandidateAbsent && readback.VolumeAbsent && readback.DirectoryAbsent &&
		readback.Candidate == authority.Dormant && readback.VerifiedRevision == authority.VerifiedRevision &&
		readback.Original.ContainerID == prior.Primary.ContainerID && startMatches &&
		readback.EndpointEpoch == prior.Route.Generation && readback.ConfigSHA256 == prior.ConfigSHA256 &&
		!readback.ObservedAt.IsZero() && readback.ObservedAt.Location() == time.UTC &&
		!readback.ObservedAt.Before(authority.RecordedAt) && !readback.ObservedAt.After(now)
}
