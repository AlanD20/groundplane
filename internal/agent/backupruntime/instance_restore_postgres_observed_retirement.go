package backupruntime

import (
	"context"
	"crypto/sha256"
	"errors"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/runner"
	"github.com/AlanD20/groundplane/internal/infra/docker/backingfence"
	"github.com/AlanD20/groundplane/internal/infra/docker/composehelper"
	"github.com/AlanD20/groundplane/internal/infra/docker/instancestage"
	"github.com/AlanD20/groundplane/internal/infra/docker/pginstancebackup"
)

type InterruptedObservedPostgresAuthority struct {
	InterruptedStoppedPostgresAuthority
	Observation         executionplan.InterruptedPostgresAdoptedObservation
	ObservationRevision int64
}

// RetireInterruptedObservedPostgresCandidate consumes a fresh recovery-only
// retirement grant. No VerifyCandidate receipt or predecessor fence is
// synthesized. It must observe the exact original inode throughout cleanup.
func RetireInterruptedObservedPostgresCandidate(
	ctx context.Context,
	authority InterruptedObservedPostgresAuthority,
	volumeRoot string,
	taskRunner runner.Runner,
	staging *Staging,
	stages *instancestage.Manager,
	postgres *pginstancebackup.RestoreExecutor,
) (_ executionplan.InterruptedAdoptedPostgresReadback, resultErr error) {
	var zero executionplan.InterruptedAdoptedPostgresReadback
	stopped, observed := authority.InterruptedStoppedPostgresAuthority, authority.Observation
	exact := stopped.InterruptedPostgresCandidateAuthority
	if ctx == nil || taskRunner == nil || staging == nil || stages == nil || postgres == nil ||
		exact.Plan.PriorRuntime == nil ||
		observed.PriorReference != *exact.Plan.PriorRuntime ||
		stopped.ShutdownRevision != observed.ShutdownRevision ||
		stopped.ShutdownRevision <= exact.CandidateGrantRevision ||
		observed.InspectionGrantRevision <= stopped.ShutdownRevision ||
		authority.ObservationRevision <= observed.InspectionGrantRevision ||
		exact.CleanupGrantRevision <= authority.ObservationRevision {
		return zero, invalidInterruptedPostgresCandidate()
	}
	if _, bounded := ctx.Deadline(); !bounded || ctx.Err() != nil {
		return zero, invalidInterruptedPostgresCandidate()
	}
	selected, err := openInterruptedPostgresCandidate(exact, volumeRoot)
	if err != nil {
		return zero, err
	}
	launch, shutdown, dormant := selected.launch, stopped.Shutdown, observed.Dormant
	if launch == nil || shutdown.ContainerID != launch.Engine.ContainerID ||
		dormant.ContainerID == shutdown.ContainerID ||
		shutdown.StartedAt.Before(*exact.Forward.StartedAt) ||
		!shutdown.FinishedAt.After(shutdown.StartedAt) ||
		!shutdown.FinishedAt.Before(exact.Forward.Deadline) ||
		shutdown.ControlSHA256 == ([sha256.Size]byte{}) ||
		observed.ObservedAt.Before(shutdown.FinishedAt) ||
		dormant.DataVolumeID != exact.Plan.CandidateVolume ||
		dormant.DataDevice != launch.Storage.Device ||
		dormant.DataInode != launch.Storage.DataInode ||
		!observed.PriorData.Valid() ||
		observed.PriorData == (backingchange.PostgresStorageIdentity{Device: dormant.DataDevice, Inode: dormant.DataInode}) {
		return zero, invalidInterruptedPostgresCandidate()
	}
	runtime, err := executionplan.OpenBackingInstanceRuntime(exact.RuntimeInput, exact.Plan)
	if err != nil {
		return zero, err
	}
	prior, err := executionplan.OpenBackingInstancePriorForRuntime(
		stopped.PriorRuntime,
		stopped.PriorAbsence,
		exact.Plan,
		exact.Forward.Executor.HostID,
		runtime.GetCompose(),
	)
	if err != nil || prior.Runtime == nil || prior.Runtime.Target.ContainerID == dormant.ContainerID {
		return zero, errors.Join(err, invalidInterruptedPostgresCandidate())
	}
	target, err := postgresCandidateTransferTarget(
		executionplan.BoundBackingChange{Attempt: exact.Forward, Plan: exact.Plan,
			Runtime: runtime, Prior: prior.Runtime},
		volumeRoot,
	)
	if err != nil {
		return zero, err
	}
	restoreInput := composehelper.DormantPostgresRestoreInput{
		Plan:         exact.Plan,
		RuntimeInput: exact.RuntimeInput,
		VolumeRoot:   volumeRoot,
		Adopted: pginstancebackup.RestoreCandidateTransfer{
			VolumeID:     dormant.DataVolumeID,
			DockerVolume: dormant.DataDockerName,
			DataDevice:   dormant.DataDevice,
			DataInode:    dormant.DataInode,
		},
	}
	request := selected.request
	request.Timeout = postgresInstanceCandidateTimeout(ctx)
	if err := staging.RequireInstanceRestoreSourceReleased(exact.Forward, request.PointID); err != nil {
		return zero, err
	}
	engine, err := backingfence.New(volumeRoot)
	if err != nil {
		return zero, err
	}
	defer func() { resultErr = errors.Join(resultErr, engine.Close()) }()
	checkOriginal := func(ctx context.Context) error {
		if err := requireStoppedPostgresOriginal(ctx, engine, prior, launch.Engine.ContainerID); err != nil {
			return err
		}
		storage, err := composehelper.InspectPostgresRetainedData(ctx, volumeRoot, prior.Runtime.Target)
		if err != nil {
			return err
		}
		if backingchange.PostgresStorageIdentity(storage) != observed.PriorData {
			return invalidInterruptedPostgresCandidate()
		}
		return staging.RequireInstanceRestoreSourceReleased(exact.Forward, request.PointID)
	}
	if err := checkOriginal(ctx); err != nil {
		return zero, err
	}
	stageAuthority := request.Stage
	openStage := func(ctx context.Context) (instancestage.PostgresRestoreRecovery, error) {
		return stages.OpenPostgresRestoreRecovery(
			ctx,
			stageAuthority,
			launch.Storage.Device,
			launch.Storage.PayloadInode,
		)
	}
	stage, err := openStage(ctx)
	if err != nil {
		return zero, err
	}
	if stage.Stage != nil {
		defer func() { resultErr = errors.Join(resultErr, stage.Stage.Close()) }()
	}
	request.Stage = stage.Spec
	if err := validateObservedPostgresRetirementStage(ctx, request, launch.Engine, shutdown, stage, postgres); err != nil {
		return zero, err
	}
	adopted, err := composehelper.RetireObservedDormantPostgresRestore(
		ctx,
		taskRunner,
		composehelper.ObservedDormantPostgresRetirementInput{
			Restore: restoreInput,
			Forward: exact.Forward, Replacement: exact.Replacement, PriorRuntime: stopped.PriorRuntime,
			Observation: observed, ObservationRevision: authority.ObservationRevision, CleanupRevision: exact.CleanupGrantRevision,
		},
		checkOriginal,
	)
	if err != nil {
		return zero, err
	}
	if err := checkOriginal(ctx); err != nil {
		return zero, err
	}
	if err := retireObservedPostgresPrivateStage(ctx, request, launch.Engine, shutdown, stage, stages, postgres, checkOriginal); err != nil {
		return zero, err
	}
	remaining, err := openStage(ctx)
	if err != nil {
		return zero, err
	}
	if remaining.Stage != nil {
		return zero, errors.Join(invalidInterruptedPostgresCandidate(), remaining.Stage.Close())
	}
	if err := validateObservedPostgresRetirementStage(ctx, request, launch.Engine, shutdown, remaining, postgres); err != nil {
		return zero, err
	}
	if err := postgres.RequireUnadoptedRestoreTarget(ctx, target); err != nil {
		return zero, err
	}
	if err := composehelper.RequireNoDormantPostgresRestore(ctx, taskRunner, restoreInput); err != nil {
		return zero, err
	}
	if err := checkOriginal(ctx); err != nil {
		return zero, err
	}
	selected.proof.ObservedAt = time.Now().UTC()
	return executionplan.InterruptedAdoptedPostgresReadback{
		InterruptedPostgresCandidateReadback: selected.proof,
		Adopted:                              adopted,
	}, nil
}

func validateObservedPostgresRetirementStage(ctx context.Context, request pginstancebackup.RestoreCandidateRequest,
	launch pginstancebackup.RestoreCandidateLaunch, shutdown executionplan.PostgresShutdownObservation,
	stage instancestage.PostgresRestoreRecovery, postgres *pginstancebackup.RestoreExecutor,
) error {
	if err := postgres.RequireRestoreVerifierAbsent(ctx, request); err != nil {
		return err
	}
	if stage.PayloadPresent {
		if err := pginstancebackup.RequireAdoptedRestoreSourceMoved(ctx, stage.Stage); err != nil {
			return err
		}
	}
	if !stage.VolumePresent {
		return postgres.RequireRestoreCandidateAbsent(ctx, request, launch.ContainerID)
	}
	return postgres.RequireStoppedOrRetiredRestorePrivateCandidate(
		ctx,
		request,
		launch,
		shutdown.StartedAt,
		shutdown.FinishedAt,
	)
}

func retireObservedPostgresPrivateStage(
	ctx context.Context,
	request pginstancebackup.RestoreCandidateRequest,
	launch pginstancebackup.RestoreCandidateLaunch,
	shutdown executionplan.PostgresShutdownObservation,
	stage instancestage.PostgresRestoreRecovery,
	stages *instancestage.Manager,
	postgres *pginstancebackup.RestoreExecutor,
	checkOriginal func(context.Context) error,
) error {
	if err := validateObservedPostgresRetirementStage(ctx, request, launch, shutdown, stage, postgres); err != nil {
		return err
	}
	if stage.VolumePresent {
		if err := postgres.RetireAdoptedRestorePrivateCandidate(ctx, request, launch, shutdown.StartedAt, shutdown.FinishedAt); err != nil {
			return err
		}
	}
	if stage.Stage == nil {
		return nil
	}
	if err := checkOriginal(ctx); err != nil {
		return err
	}
	if err := stages.RemovePostgresRestoreRecovery(ctx, stage); err != nil {
		return err
	}
	return stage.Stage.Close()
}
