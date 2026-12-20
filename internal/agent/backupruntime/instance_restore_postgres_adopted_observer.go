package backupruntime

import (
	"context"
	"crypto/sha256"
	"errors"
	"strings"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/runner"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/docker/backingfence"
	"github.com/AlanD20/groundplane/internal/infra/docker/composehelper"
	"github.com/AlanD20/groundplane/internal/infra/docker/instancestage"
	"github.com/AlanD20/groundplane/internal/infra/docker/pginstancebackup"
)

type InterruptedAdoptedPostgresObservation struct {
	Unadopted      bool
	Dormant        executionplan.DormantBackingCandidate
	PriorReference workexecution.Input
	PriorData      backingchange.PostgresStorageIdentity
	ObservedAt     time.Time
}

// ObserveInterruptedAdoptedPostgresCandidate has no forward or cleanup
// effects. It binds the existing dormant runtime to the stopped-helper
// grant, the adopted data inode and the still-serving, distinct predecessor.
func ObserveInterruptedAdoptedPostgresCandidate(
	ctx context.Context,
	authority InterruptedStoppedPostgresAuthority,
	volumeRoot string,
	taskRunner runner.Runner,
	staging *Staging,
	stages *instancestage.Manager,
	postgres *pginstancebackup.RestoreExecutor,
	verifyGenerated func(context.Context, executionplan.BoundBackingChange) error,
) (_ InterruptedAdoptedPostgresObservation, resultErr error) {
	var zero InterruptedAdoptedPostgresObservation
	if ctx == nil || taskRunner == nil || staging == nil || stages == nil || postgres == nil ||
		verifyGenerated == nil ||
		authority.Launch == nil ||
		authority.Plan.PriorRuntime == nil ||
		authority.ShutdownRevision <= authority.CandidateGrantRevision ||
		authority.CleanupGrantRevision <= authority.ShutdownRevision {
		return zero, invalidInterruptedPostgresCandidate()
	}
	if _, bounded := ctx.Deadline(); !bounded || ctx.Err() != nil {
		return zero, invalidInterruptedPostgresCandidate()
	}
	exact := authority.InterruptedPostgresCandidateAuthority
	selected, err := openInterruptedPostgresCandidate(exact, volumeRoot)
	if err != nil {
		return zero, err
	}
	launch, shutdown := selected.launch, authority.Shutdown
	if launch == nil || shutdown.ContainerID != launch.Engine.ContainerID ||
		shutdown.StartedAt.Before(*exact.Forward.StartedAt) ||
		!shutdown.FinishedAt.After(shutdown.StartedAt) ||
		!shutdown.FinishedAt.Before(exact.Forward.Deadline) ||
		shutdown.ControlSHA256 == ([sha256.Size]byte{}) {
		return zero, invalidInterruptedPostgresCandidate()
	}
	runtime, err := executionplan.OpenBackingInstanceRuntime(exact.RuntimeInput, exact.Plan)
	if err != nil {
		return zero, err
	}
	prior, err := executionplan.OpenBackingInstancePriorForRuntime(
		authority.PriorRuntime,
		authority.PriorAbsence,
		exact.Plan,
		exact.Forward.Executor.HostID,
		runtime.GetCompose(),
	)
	if err != nil || prior.Runtime == nil {
		return zero, errors.Join(err, invalidInterruptedPostgresCandidate())
	}
	bound := executionplan.BoundBackingChange{
		Attempt: exact.Forward,
		Plan:    exact.Plan,
		Runtime: runtime,
		Prior:   prior.Runtime,
	}
	target, err := postgresCandidateTransferTarget(bound, volumeRoot)
	if err != nil {
		return zero, err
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
	readPrior := func(ctx context.Context) (backingchange.PostgresStorageIdentity, error) {
		if err := requireStoppedPostgresOriginal(ctx, engine, prior, launch.Engine.ContainerID); err != nil {
			return backingchange.PostgresStorageIdentity{}, err
		}
		observed, err := composehelper.InspectPostgresRetainedData(ctx, volumeRoot, prior.Runtime.Target)
		return backingchange.PostgresStorageIdentity(observed), err
	}
	adopted, err := postgres.RestoreCandidateAdopted(ctx, target)
	if err != nil {
		return zero, err
	}
	if !adopted {
		return confirmInterruptedUnadoptedPostgres(ctx, *exact.Plan.PriorRuntime, readPrior,
			func(ctx context.Context) error {
				return composehelper.RequireNoDormantPostgresRestore(
					ctx,
					taskRunner,
					composehelper.DormantPostgresRestoreInput{
						Plan: exact.Plan, RuntimeInput: exact.RuntimeInput, VolumeRoot: volumeRoot,
						Adopted: pginstancebackup.RestoreCandidateTransfer{VolumeID: target.CandidateVolumeID,
							DockerVolume: "gp_vol_" + strings.ToLower(
								target.CandidateVolumeID,
							), DataDevice: launch.Storage.Device, DataInode: launch.Storage.DataInode},
					},
				)
			}, func(ctx context.Context) error { return postgres.RequireUnadoptedRestoreTarget(ctx, target) })
	}
	opened, err := stages.OpenPostgresRestoreRecovery(
		ctx,
		request.Stage,
		launch.Storage.Device,
		launch.Storage.PayloadInode,
	)
	if err != nil {
		return zero, err
	}
	if opened.Stage != nil {
		defer func() { resultErr = errors.Join(resultErr, opened.Stage.Close()) }()
	}
	if opened.Stage == nil || !opened.PayloadPresent || !opened.VolumePresent {
		return zero, invalidInterruptedPostgresCandidate()
	}
	request.Stage = opened.Spec
	storage := pginstancebackup.RestoreCandidateStorage{
		Stage:         request.Stage,
		DockerVolume:  launch.Engine.StageVolumeName,
		PayloadDevice: launch.Storage.Device,
		PayloadInode:  launch.Storage.PayloadInode,
		DataDirectory: "data",
		DataDevice:    launch.Storage.Device,
		DataInode:     launch.Storage.DataInode,
	}
	return confirmInterruptedAdoptedPostgresCandidate(
		ctx,
		*exact.Plan.PriorRuntime,
		prior.Runtime.Target.ContainerID,
		launch.Engine.ContainerID,
		readPrior,
		func(ctx context.Context) (pginstancebackup.RestoreCandidateTransfer, error) {
			if err := staging.RequireInstanceRestoreSourceReleased(exact.Forward, request.PointID); err != nil {
				return pginstancebackup.RestoreCandidateTransfer{}, err
			}
			if err := verifyGenerated(ctx, bound); err != nil {
				return pginstancebackup.RestoreCandidateTransfer{}, err
			}
			return postgres.ObserveAdoptedRestorePrivateCandidate(ctx, request, launch.Engine, shutdown.StartedAt,
				shutdown.FinishedAt, shutdown.ControlSHA256, target, opened.Stage, storage)
		},
		func(ctx context.Context, adopted pginstancebackup.RestoreCandidateTransfer) (executionplan.DormantBackingCandidate, error) {
			return composehelper.ObserveExistingDormantPostgresRestore(
				ctx,
				taskRunner,
				composehelper.DormantPostgresRestoreInput{
					Plan: exact.Plan, RuntimeInput: exact.RuntimeInput, VolumeRoot: volumeRoot, Adopted: adopted,
				},
			)
		},
	)
}

func confirmInterruptedUnadoptedPostgres(ctx context.Context, prior workexecution.Input,
	readPrior func(context.Context) (backingchange.PostgresStorageIdentity, error),
	requireEmptyCompose, requireUnadopted func(context.Context) error,
) (InterruptedAdoptedPostgresObservation, error) {
	var zero InterruptedAdoptedPostgresObservation
	before, err := readPrior(ctx)
	if err != nil {
		return zero, err
	}
	if !before.Valid() {
		return zero, invalidInterruptedPostgresCandidate()
	}
	if err := requireEmptyCompose(ctx); err != nil {
		return zero, err
	}
	if err := requireUnadopted(ctx); err != nil {
		return zero, err
	}
	after, err := readPrior(ctx)
	if err != nil {
		return zero, err
	}
	if after != before {
		return zero, invalidInterruptedPostgresCandidate()
	}
	return InterruptedAdoptedPostgresObservation{
		Unadopted:      true,
		PriorReference: prior,
		PriorData:      before,
		ObservedAt:     time.Now().UTC(),
	}, nil
}

func confirmInterruptedAdoptedPostgresCandidate(
	ctx context.Context,
	prior workexecution.Input,
	originalID, helperID string,
	readPrior func(context.Context) (backingchange.PostgresStorageIdentity, error),
	readTransfer func(context.Context) (pginstancebackup.RestoreCandidateTransfer, error),
	readDormant func(context.Context, pginstancebackup.RestoreCandidateTransfer) (executionplan.DormantBackingCandidate, error),
) (InterruptedAdoptedPostgresObservation, error) {
	var zero InterruptedAdoptedPostgresObservation
	priorData, err := readPrior(ctx)
	if err != nil {
		return zero, err
	}
	adopted, err := readTransfer(ctx)
	if err != nil {
		return zero, err
	}
	if !priorData.Valid() ||
		priorData == (backingchange.PostgresStorageIdentity{Device: adopted.DataDevice, Inode: adopted.DataInode}) {
		return zero, invalidInterruptedPostgresCandidate()
	}
	dormant, err := readDormant(ctx, adopted)
	if err != nil {
		return zero, err
	}
	if _, err := dormant.Generation(); err != nil || dormant.ContainerID == originalID ||
		dormant.ContainerID == helperID ||
		dormant.DataVolumeID != adopted.VolumeID ||
		dormant.DataDockerName != adopted.DockerVolume ||
		dormant.DataInode != adopted.DataInode ||
		dormant.DataDevice != adopted.DataDevice {
		return zero, invalidInterruptedPostgresCandidate()
	}
	after, err := readTransfer(ctx)
	if err != nil {
		return zero, err
	}
	if after != adopted {
		return zero, invalidInterruptedPostgresCandidate()
	}
	now, err := readPrior(ctx)
	if err != nil {
		return zero, err
	}
	if now != priorData {
		return zero, invalidInterruptedPostgresCandidate()
	}
	if err := ctx.Err(); err != nil {
		return zero, err
	}
	return InterruptedAdoptedPostgresObservation{
		Dormant:        dormant,
		PriorReference: prior,
		PriorData:      priorData,
		ObservedAt:     time.Now().UTC(),
	}, nil
}
