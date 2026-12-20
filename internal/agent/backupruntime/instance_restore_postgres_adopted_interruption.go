package backupruntime

import (
	"context"
	"crypto/sha256"
	"errors"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/runner"
	"github.com/AlanD20/groundplane/internal/infra/docker/composehelper"
	"github.com/AlanD20/groundplane/internal/infra/docker/instancestage"
	"github.com/AlanD20/groundplane/internal/infra/docker/pginstancebackup"
)

// InterruptedAdoptedPostgresAuthority describes the distinct cleanup grant
// after VerifyCandidate, while no predecessor fence has been authorized.
type InterruptedAdoptedPostgresAuthority struct {
	InterruptedPostgresCandidateAuthority
	Verified         backingchange.Receipt
	VerifiedRevision int64
	Dormant          executionplan.DormantBackingCandidate
	Shutdown         executionplan.PostgresShutdownObservation
	PriorRuntime     []byte
	PriorAbsence     []byte
}

func RetireInterruptedAdoptedPostgresCandidate(ctx context.Context, authority InterruptedAdoptedPostgresAuthority,
	volumeRoot string, taskRunner runner.Runner, staging *Staging, stages *instancestage.Manager,
	postgres *pginstancebackup.RestoreExecutor,
) (executionplan.InterruptedAdoptedPostgresReadback, error) {
	var zero executionplan.InterruptedAdoptedPostgresReadback
	exact := authority.InterruptedPostgresCandidateAuthority
	if ctx == nil || taskRunner == nil || staging == nil || stages == nil || postgres == nil ||
		authority.VerifiedRevision <= exact.CandidateGrantRevision || exact.CleanupGrantRevision <= authority.VerifiedRevision ||
		authority.Verified.Effect != exact.CandidateGrant {
		return zero, invalidInterruptedPostgresCandidate()
	}
	if _, bounded := ctx.Deadline(); !bounded || ctx.Err() != nil {
		return zero, invalidInterruptedPostgresCandidate()
	}
	selected, err := openInterruptedPostgresCandidate(exact, volumeRoot)
	if err != nil {
		return zero, err
	}
	dormant, launch := authority.Dormant, selected.launch
	generation, err := dormant.Generation()
	if err != nil || launch == nil || dormant.ContainerID == launch.Engine.ContainerID ||
		dormant.DataVolumeID != exact.Plan.CandidateVolume || dormant.DataDevice != launch.Storage.Device || dormant.DataInode != launch.Storage.DataInode ||
		authority.Shutdown.ContainerID != launch.Engine.ContainerID || exact.Forward.StartedAt == nil ||
		authority.Shutdown.StartedAt.Before(*exact.Forward.StartedAt) ||
		!authority.Shutdown.FinishedAt.After(authority.Shutdown.StartedAt) ||
		!authority.Shutdown.FinishedAt.Before(exact.Forward.Deadline) ||
		authority.Shutdown.ControlSHA256 == ([sha256.Size]byte{}) ||
		authority.Verified.Observed != generation || authority.Verified.Proof != generation.Runtime {
		return zero, invalidInterruptedPostgresCandidate()
	}
	request := selected.request
	request.Timeout = postgresInstanceCandidateTimeout(ctx)
	verifySource := func() error { return staging.RequireInstanceRestoreSourceReleased(exact.Forward, request.PointID) }
	if err := verifySource(); err != nil {
		return zero, err
	}
	adopted, err := composehelper.RetireDormantPostgresRestore(
		ctx,
		taskRunner,
		composehelper.DormantPostgresRetirementInput{
			Restore: composehelper.DormantPostgresRestoreInput{
				Plan: exact.Plan, RuntimeInput: exact.RuntimeInput, VolumeRoot: volumeRoot,
				Adopted: pginstancebackup.RestoreCandidateTransfer{
					VolumeID: dormant.DataVolumeID, DockerVolume: dormant.DataDockerName, DataDevice: dormant.DataDevice, DataInode: dormant.DataInode,
				},
			},
			Forward: exact.Forward, Replacement: exact.Replacement, Verified: authority.Verified,
			VerifiedRevision: authority.VerifiedRevision, CleanupRevision: exact.CleanupGrantRevision, Dormant: dormant,
			PriorRuntime: authority.PriorRuntime, PriorAbsence: authority.PriorAbsence,
		},
	)
	if err != nil {
		return zero, err
	}
	if err := retireAdoptedPrivatePostgresStage(ctx, request, *launch, authority.Shutdown, stages, postgres, selected.toolsImage); err != nil {
		return zero, err
	}
	if err := verifySource(); err != nil {
		return zero, err
	}
	selected.proof.ObservedAt = time.Now().UTC()
	return executionplan.InterruptedAdoptedPostgresReadback{
		InterruptedPostgresCandidateReadback: selected.proof,
		Adopted:                              adopted,
	}, nil
}

func retireAdoptedPrivatePostgresStage(
	ctx context.Context,
	request pginstancebackup.RestoreCandidateRequest,
	recorded postgresInstanceCandidateLaunch,
	shutdown executionplan.PostgresShutdownObservation,
	stages *instancestage.Manager,
	postgres *pginstancebackup.RestoreExecutor,
	tools string,
) error {
	present, err := stages.VolumePresent(ctx, request.Stage)
	if err != nil {
		return err
	}
	if present {
		stage, err := stages.Open(ctx, request.Stage)
		if err != nil {
			return err
		}
		dir, device, inode, err := stage.DuplicateDirectory()
		if dir != nil {
			err = errors.Join(err, dir.Close())
		}
		if err == nil && (device != recorded.Storage.Device || inode != recorded.Storage.PayloadInode) {
			err = invalidInterruptedPostgresCandidate()
		}
		if err != nil {
			return errors.Join(err, stage.Close())
		}
		err = postgres.RetireRestoreVerifier(ctx, request, tools)
		if err == nil {
			err = postgres.RetireAdoptedRestorePrivateCandidate(
				ctx,
				request,
				recorded.Engine,
				shutdown.StartedAt,
				shutdown.FinishedAt,
			)
		}
		if err := errors.Join(err, stage.Close()); err != nil {
			return err
		}
	} else if err := postgres.RequireRestoreCandidateAbsent(ctx, request, recorded.Engine.ContainerID); err != nil {
		return err
	}
	if err := stages.Remove(ctx, request.Stage); err != nil {
		return err
	}
	absent, err := stages.Absent(ctx, request.Stage)
	if err != nil {
		return err
	}
	if !absent {
		return invalidInterruptedPostgresCandidate()
	}
	if err := postgres.RequireRestoreVerifierAbsent(ctx, request); err != nil {
		return err
	}
	return postgres.RequireRestoreCandidateAbsent(ctx, request, recorded.Engine.ContainerID)
}
