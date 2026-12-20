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
	"github.com/AlanD20/groundplane/internal/infra/docker/backingfence"
	"github.com/AlanD20/groundplane/internal/infra/docker/backingproxy"
	"github.com/AlanD20/groundplane/internal/infra/docker/composehelper"
	"github.com/AlanD20/groundplane/internal/infra/docker/instancestage"
	"github.com/AlanD20/groundplane/internal/infra/docker/pginstancebackup"
)

type InterruptedStoppedPostgresAuthority struct {
	InterruptedPostgresCandidateAuthority
	Shutdown            executionplan.PostgresShutdownObservation
	ShutdownRevision    int64
	TransferRevision    int64
	PlacementRevision   int64
	PlacementAdmittedAt time.Time
	DormantRevision     int64
	Dormant             *executionplan.DormantBackingCandidate
	PriorRuntime        []byte
	PriorAbsence        []byte
}

// RetireInterruptedStoppedPostgresCandidate retires the stopped private stage.
// Adopted Managed storage also requires separate custody and an unused Docker
// destination. Both paths verify destination absence and the unchanged original.
func RetireInterruptedStoppedPostgresCandidate(
	ctx context.Context,
	authority InterruptedStoppedPostgresAuthority,
	volumeRoot string,
	commands runner.Runner,
	staging *Staging,
	stages *instancestage.Manager,
	postgres *pginstancebackup.RestoreExecutor,
	custody ManagedPostgresStorageCustody,
) (_ executionplan.InterruptedPostgresStoppedReadback, resultErr error) {
	var zero executionplan.InterruptedPostgresStoppedReadback
	if ctx == nil || staging == nil || stages == nil || postgres == nil || authority.Launch == nil ||
		authority.ShutdownRevision <= authority.CandidateGrantRevision || authority.CleanupGrantRevision <= authority.ShutdownRevision {
		return zero, invalidInterruptedPostgresCandidate()
	}
	if authority.TransferRevision != 0 && (authority.Plan.Mode != backingchange.Managed ||
		authority.TransferRevision <= authority.ShutdownRevision || authority.TransferRevision >= authority.CleanupGrantRevision) {
		return zero, invalidInterruptedPostgresCandidate()
	}
	if (authority.PlacementRevision == 0) != authority.PlacementAdmittedAt.IsZero() ||
		authority.PlacementRevision != 0 && (authority.TransferRevision == 0 ||
			authority.PlacementRevision <= authority.TransferRevision || authority.PlacementRevision >= authority.CleanupGrantRevision) {
		return zero, invalidInterruptedPostgresCandidate()
	}
	if (authority.DormantRevision == 0) != (authority.Dormant == nil) ||
		authority.Dormant != nil &&
			(authority.Plan.Mode != backingchange.Managed || authority.Plan.PriorAbsence == nil ||
				authority.PlacementRevision == 0 || authority.DormantRevision <= authority.PlacementRevision ||
				authority.DormantRevision >= authority.CleanupGrantRevision) {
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
	shutdown, launch := authority.Shutdown, selected.launch
	if launch == nil || shutdown.ContainerID != launch.Engine.ContainerID ||
		shutdown.StartedAt.Before(*exact.Forward.StartedAt) ||
		!shutdown.FinishedAt.After(shutdown.StartedAt) ||
		!shutdown.FinishedAt.Before(exact.Forward.Deadline) ||
		shutdown.ControlSHA256 == ([sha256.Size]byte{}) {
		return zero, invalidInterruptedPostgresCandidate()
	}
	engine, err := backingfence.New(volumeRoot)
	if err != nil {
		return zero, err
	}
	defer func() { resultErr = errors.Join(resultErr, engine.Close()) }()
	isManaged := exact.Plan.Mode == backingchange.Managed
	var target pginstancebackup.RestoreCandidateVolumeTarget
	var managedOriginal backingchange.ManagedPostgresTopology
	var checkOriginal func(context.Context) error
	if isManaged {
		target, managedOriginal, err = openManagedStoppedPostgresTarget(
			authority,
			volumeRoot,
			launch.Engine.ContainerID,
		)
		if err != nil {
			return zero, err
		}
		if managedOriginal.PrimaryStorage == (backingchange.PostgresStorageIdentity{Device: launch.Storage.Device, Inode: launch.Storage.DataInode}) {
			return zero, invalidInterruptedPostgresCandidate()
		}
		proxy, err := backingproxy.New(commands)
		if err != nil {
			return zero, err
		}
		defer func() { resultErr = errors.Join(resultErr, proxy.Close()) }()
		checkOriginal = managedStoppedPostgresOriginalCheck(
			engine,
			proxy,
			managedOriginal,
			volumeRoot,
			authority.PlacementRevision == 0,
			exact.Plan.PriorAbsence != nil,
		)
	} else {
		var prior executionplan.BackingInstancePriorProof
		target, prior, err = openDirectStoppedPostgresTarget(authority, volumeRoot)
		if err != nil {
			return zero, err
		}
		checkOriginal = func(ctx context.Context) error {
			return requireStoppedPostgresOriginal(ctx, engine, prior, launch.Engine.ContainerID)
		}
	}
	request := selected.request
	request.Timeout = postgresInstanceCandidateTimeout(ctx)
	originalBoundary := func(ctx context.Context) error {
		if err := staging.RequireInstanceRestoreSourceReleased(exact.Forward, request.PointID); err != nil {
			return err
		}
		return checkOriginal(ctx)
	}
	openStage := func(ctx context.Context) (instancestage.PostgresRestoreRecovery, error) {
		return stages.OpenPostgresRestoreRecovery(
			ctx,
			request.Stage,
			launch.Storage.Device,
			launch.Storage.PayloadInode,
		)
	}
	var retirementRevision int64
	if authority.TransferRevision != 0 {
		input := composehelper.ManagedPostgresPreverificationInput{
			Forward:             exact.Forward,
			Replacement:         exact.Replacement,
			Plan:                exact.Plan,
			Authority:           *exact.ManagedEndpoint,
			AuthorityInput:      exact.ManagedEndpointInput,
			RuntimeInput:        exact.RuntimeInput,
			VolumeRoot:          volumeRoot,
			PriorRuntime:        authority.PriorRuntime,
			PriorAbsence:        authority.PriorAbsence,
			PlacementRevision:   authority.PlacementRevision,
			PlacementAdmittedAt: authority.PlacementAdmittedAt,
			Dormant:             authority.Dormant,
			Adopted: pginstancebackup.RestoreCandidateTransfer{
				VolumeID: target.CandidateVolumeID, DockerVolume: "gp_vol_" + strings.ToLower(target.CandidateVolumeID),
				DataDevice: launch.Storage.Device, DataInode: launch.Storage.DataInode,
			},
		}
		retirementRevision, err = retireManagedPostgresPreverificationCandidate(
			ctx,
			commands,
			input,
			authority,
			request,
			*launch,
			originalBoundary,
			openStage,
			stages,
			postgres,
			custody,
		)
		if err != nil {
			return zero, err
		}
	}
	readBoundary := func(ctx context.Context) error {
		if err := postgres.RequireUnadoptedRestoreTarget(ctx, target); err != nil {
			return err
		}
		return originalBoundary(ctx)
	}
	if err := readBoundary(ctx); err != nil {
		return zero, err
	}
	if retirementRevision == 0 {
		if err := retireStoppedPostgresStage(ctx, request, *launch, shutdown, readBoundary, openStage, stages, postgres, isManaged); err != nil {
			return zero, err
		}
	}
	selected.proof.ObservedAt = time.Now().UTC()
	return executionplan.InterruptedPostgresStoppedReadback{InterruptedPostgresCandidateReadback: selected.proof,
		ShutdownRevision: authority.ShutdownRevision, TransferRevision: authority.TransferRevision,
		PlacementRevision: authority.PlacementRevision, RetirementRevision: retirementRevision,
		AdoptionDestinationAbsent: true}, nil
}

func openDirectStoppedPostgresTarget(authority InterruptedStoppedPostgresAuthority, volumeRoot string,
) (pginstancebackup.RestoreCandidateVolumeTarget, executionplan.BackingInstancePriorProof, error) {
	var zero pginstancebackup.RestoreCandidateVolumeTarget
	var noPrior executionplan.BackingInstancePriorProof
	exact := authority.InterruptedPostgresCandidateAuthority
	runtime, err := executionplan.OpenBackingInstanceRuntime(exact.RuntimeInput, exact.Plan)
	if err != nil {
		return zero, noPrior, err
	}
	prior, err := executionplan.OpenBackingInstancePriorForRuntime(
		authority.PriorRuntime,
		authority.PriorAbsence,
		exact.Plan,
		exact.Forward.Executor.HostID,
		runtime.GetCompose(),
	)
	if err != nil {
		return zero, noPrior, err
	}
	target, err := postgresCandidateTransferTarget(
		executionplan.BoundBackingChange{Attempt: exact.Forward, Plan: exact.Plan,
			Runtime: runtime, Prior: prior.Runtime, PriorAbsence: prior.Absence},
		volumeRoot,
	)
	return target, prior, err
}

func requireStoppedPostgresOriginal(
	ctx context.Context,
	engine *backingfence.Executor,
	prior executionplan.BackingInstancePriorProof,
	helperID string,
) error {
	if original := prior.Runtime; original != nil {
		if original.Target.Engine != backingchange.Postgres || original.Target.ContainerID == helperID {
			return invalidInterruptedPostgresCandidate()
		}
		observation, err := engine.Inspect(ctx, original.Target)
		if err != nil {
			return err
		}
		policy := original.Target.RestartPolicy
		if observation.Status != backingfence.Running ||
			(policy.Name != "" && observation.RestartDisabled != (policy.Name == "no")) {
			return invalidInterruptedPostgresCandidate()
		}
		return nil
	}
	absence := prior.Absence
	if absence == nil || absence.ConsumerDockerID == "" {
		return invalidInterruptedPostgresCandidate()
	}
	target := backingfence.AbsenceTarget{
		ProjectID:       absence.ProjectID,
		EnvironmentID:   absence.EnvironmentID,
		ServiceID:       absence.ServiceID,
		ConsumerNetwork: backingfence.AbsenceNetwork{ID: absence.ConsumerNetworkID, DockerID: absence.ConsumerDockerID},
	}
	if absence.PriorRuntime != nil {
		target.PriorContainerID = absence.PriorRuntime.ContainerID
		if target.PriorContainerID == helperID {
			return invalidInterruptedPostgresCandidate()
		}
	}
	if volume := absence.RetainedVolume; volume != nil {
		target.RetainedVolumes = []backingfence.AbsenceVolume{{ID: volume.ID, Key: volume.Key}}
	}
	_, err := engine.ProveAbsence(ctx, target)
	return err
}

func retireStoppedPostgresStage(
	ctx context.Context,
	request pginstancebackup.RestoreCandidateRequest,
	launch postgresInstanceCandidateLaunch,
	shutdown executionplan.PostgresShutdownObservation,
	readBoundary func(context.Context) error,
	openStage func(context.Context) (instancestage.PostgresRestoreRecovery, error),
	stages *instancestage.Manager,
	postgres *pginstancebackup.RestoreExecutor,
	requireExactLayout bool,
) (resultErr error) {
	opened, err := openStage(ctx)
	if err != nil {
		return err
	}
	expectedStage := request.Stage
	request.Stage = opened.Spec
	closed := false
	defer func() {
		if opened.Stage != nil && !closed {
			resultErr = errors.Join(resultErr, opened.Stage.Close())
		}
	}()
	checkStage := func(ctx context.Context) error {
		if requireExactLayout && (opened.Spec != expectedStage || opened.VolumePresent && !opened.PayloadPresent) {
			return invalidInterruptedPostgresCandidate()
		}
		if !opened.PayloadPresent {
			return nil
		}
		storage, err := observePostgresInstanceCandidateInodes(ctx, opened.Stage)
		if err != nil {
			return err
		}
		if storage != launch.Storage {
			return invalidInterruptedPostgresCandidate()
		}
		return nil
	}
	if err := checkStage(ctx); err != nil {
		return err
	}
	if opened.VolumePresent {
		if err := readBoundary(ctx); err != nil {
			return err
		}
		if err := postgres.RequireRestoreVerifierAbsent(ctx, request); err != nil {
			return err
		}
		if err := postgres.RetireStoppedUnadoptedRestoreCandidate(ctx, request, launch.Engine, shutdown.StartedAt, shutdown.FinishedAt,
			shutdown.ControlSHA256, func(ctx context.Context) error {
				return errors.Join(readBoundary(ctx), checkStage(ctx))
			}); err != nil {
			return err
		}
	}
	verifyAbsent := func(ctx context.Context) error {
		if err := postgres.RequireRestoreCandidateAbsent(ctx, request, launch.Engine.ContainerID); err != nil {
			return err
		}
		return postgres.RequireRestoreVerifierAbsent(ctx, request)
	}
	if err := verifyAbsent(ctx); err != nil {
		return err
	}
	if opened.Stage != nil {
		if err := errors.Join(readBoundary(ctx), checkStage(ctx)); err != nil {
			return err
		}
		if err := stages.RemovePostgresRestoreRecovery(ctx, opened); err != nil {
			return err
		}
		closed = true
		if err := opened.Stage.Close(); err != nil {
			return err
		}
	}
	remaining, err := openStage(ctx)
	if err != nil {
		return err
	}
	if remaining.Stage != nil {
		return errors.Join(invalidInterruptedPostgresCandidate(), remaining.Stage.Close())
	}
	if err := verifyAbsent(ctx); err != nil {
		return err
	}
	return readBoundary(ctx)
}
