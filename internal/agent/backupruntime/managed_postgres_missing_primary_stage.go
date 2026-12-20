package backupruntime

import (
	"context"
	"errors"
	"strings"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/docker/pginstancebackup"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

// RetireManagedPostgresMissingPrimaryStage retires only the stopped archive
// helper and its private stage after the exact adopted candidate is recorded.
// The caller must reattest both durable dormancy and the host runtime.
func RetireManagedPostgresMissingPrimaryStage(ctx context.Context, assignment *agentpb.BackingChangeAssignment,
	bound executionplan.BoundBackingChange, started workexecution.Attempt, recovered ManagedPostgresCandidateRecovery,
	volumeRoot string, dependencies PostgresInstanceCandidateDependencies,
	requireDormant func(context.Context, pginstancebackup.RestoreCandidateTransfer) error,
) (resultErr error) {
	if ctx == nil || requireDormant == nil || bound.Plan.Mode != backingchange.Managed ||
		bound.Plan.Operation != backingchange.RestoreInstance || bound.ManagedPredecessorAbsence == nil ||
		bound.ManagedPredecessor != nil || len(bound.Cutover.Receipts) != 0 ||
		!workexecution.SameAssignment(
			bound.Attempt,
			started,
		) || recovered.Effect.Step != backingchange.VerifyCandidate ||
		recovered.GrantRevision <= 0 || dependencies.Postgres == nil || dependencies.Stages == nil {
		return invalidPostgresInstanceCandidate()
	}
	result, _, err := readManagedPostgresStoppedPhysicalCandidate(
		ctx,
		assignment,
		bound,
		started,
		recovered,
		volumeRoot,
		dependencies,
	)
	if err != nil {
		return err
	}
	request, launch, storage := result.request(ctx), result.Launch.Engine, result.Runtime.Storage
	original := bound.ManagedPredecessorAbsence.Topology
	data := backingchange.PostgresStorageIdentity{Device: storage.DataDevice, Inode: storage.DataInode}
	if launch.ContainerID == original.Primary.ContainerID || launch.ContainerID == original.Proxy.ContainerID ||
		!data.Valid() || data == original.PrimaryStorage {
		return invalidPostgresInstanceCandidate()
	}
	expected := pginstancebackup.RestoreCandidateTransfer{VolumeID: bound.Plan.CandidateVolume,
		DockerVolume: "gp_vol_" + strings.ToLower(
			bound.Plan.CandidateVolume,
		), DataDevice: data.Device, DataInode: data.Inode}
	assertDormant := func(ctx context.Context) error { return requireDormant(ctx, expected) }
	stages, postgres := dependencies.Stages, dependencies.Postgres
	opened, err := stages.OpenPostgresRestoreRecovery(ctx, request.Stage, storage.PayloadDevice, storage.PayloadInode)
	if err != nil {
		return err
	}
	held := opened.Stage != nil
	defer func() {
		if held {
			resultErr = errors.Join(resultErr, opened.Stage.Close())
		}
	}()
	if opened.Spec != request.Stage {
		return invalidPostgresInstanceCandidate()
	}
	if err := validateObservedPostgresRetirementStage(ctx, request, launch, recovered.Shutdown, opened, postgres); err != nil {
		return err
	}
	if err := assertDormant(ctx); err != nil {
		return err
	}
	if opened.VolumePresent {
		if err := postgres.RetireAdoptedRestorePrivateCandidate(
			ctx, request, launch, recovered.Shutdown.StartedAt, recovered.Shutdown.FinishedAt); err != nil {
			return err
		}
	}
	if held {
		if err := assertDormant(ctx); err != nil {
			return err
		}
		if err := stages.RemovePostgresRestoreRecovery(ctx, opened); err != nil {
			return err
		}
		held = false
		if err := opened.Stage.Close(); err != nil {
			return err
		}
	}
	remaining, err := stages.OpenPostgresRestoreRecovery(
		ctx,
		request.Stage,
		storage.PayloadDevice,
		storage.PayloadInode,
	)
	if err != nil {
		return err
	}
	if remaining.Stage != nil {
		return errors.Join(invalidPostgresInstanceCandidate(), remaining.Stage.Close())
	}
	if err := validateObservedPostgresRetirementStage(ctx, request, launch, recovered.Shutdown, remaining, postgres); err != nil {
		return err
	}
	return assertDormant(ctx)
}
