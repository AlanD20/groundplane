package backupruntime

import (
	"context"
	"errors"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/infra/docker/backingfence"
	"github.com/AlanD20/groundplane/internal/infra/docker/composehelper"
	"github.com/AlanD20/groundplane/internal/infra/docker/instancestage"
	"github.com/AlanD20/groundplane/internal/infra/docker/pginstancebackup"
)

func RetireInterruptedPostgresLogicalCandidate(
	ctx context.Context,
	authority InterruptedPostgresLogicalCandidateAuthority,
	grant executionplan.InterruptedPostgresLogicalCleanupGrant,
	priorRuntime []byte,
	volumeRoot string,
	staging *Staging,
	stages *instancestage.Manager,
	postgres *pginstancebackup.RestoreExecutor,
) (_ executionplan.InterruptedPostgresLogicalCleanupResult, resultErr error) {
	var zero executionplan.InterruptedPostgresLogicalCleanupResult
	if ctx == nil || stages == nil || postgres == nil || staging == nil || grant.Validate() != nil ||
		grant.Observation.LaunchRevision != authority.LaunchRevision {
		return zero, invalidInterruptedPostgresCandidate()
	}
	request, err := openInterruptedPostgresLogicalRequest(authority, volumeRoot)
	if err != nil {
		return zero, err
	}
	target, prior, managedStorage, err := openInterruptedLogicalCleanupBoundary(authority, priorRuntime, volumeRoot)
	if err != nil {
		return zero, err
	}
	if prior.ContainerID == authority.Launch.GetContainerId() {
		return zero, invalidInterruptedPostgresCandidate()
	}
	fence, err := backingfence.New(volumeRoot)
	if err != nil {
		return zero, err
	}
	defer func() { resultErr = errors.Join(resultErr, fence.Close()) }()
	verify := func(ctx context.Context) error {
		if err := staging.RequireInstanceRestoreSourceReleased(authority.Forward, authority.Plan.RecoveryPoint); err != nil {
			return err
		}
		if err := postgres.RequireUnadoptedRestoreTarget(ctx, target); err != nil {
			return err
		}
		observed, err := fence.Inspect(ctx, prior)
		if err != nil {
			return err
		}
		if observed.Status != backingfence.Running || observed.RestartDisabled != (prior.RestartPolicy.Name == "no") {
			return invalidInterruptedPostgresCandidate()
		}
		storage, err := composehelper.InspectPostgresRetainedData(ctx, volumeRoot, prior)
		if err != nil {
			return err
		}
		identity := backingchange.PostgresStorageIdentity(storage)
		if identity == grant.Observation.Payload || managedStorage.Valid() && identity != managedStorage {
			return invalidInterruptedPostgresCandidate()
		}
		return ctx.Err()
	}
	observed, err := postgres.RetireInterruptedLogicalRestoreCandidate(
		ctx, request, authority.Launch, grant, authority.Replacement, stages, verify)
	if err != nil {
		return zero, err
	}
	_, key, err := executionplan.BackingInstanceRestoreStagingIdentity(
		authority.Forward.TaskID,
		authority.Forward.ID,
		authority.Plan.RecoveryPoint,
	)
	if err != nil {
		return zero, err
	}
	return executionplan.InterruptedPostgresLogicalCleanupResult{
		Observation: observed, GrantRevision: grant.Revision, SourceRecoveryKey: [32]byte(key),
	}, nil
}

func openInterruptedLogicalCleanupBoundary(
	authority InterruptedPostgresLogicalCandidateAuthority,
	priorRuntime []byte,
	volumeRoot string,
) (pginstancebackup.RestoreCandidateVolumeTarget, backingchange.FenceTarget, backingchange.PostgresStorageIdentity, error) {
	var noTarget pginstancebackup.RestoreCandidateVolumeTarget
	var noPrior backingchange.FenceTarget
	var storage backingchange.PostgresStorageIdentity
	runtime, err := openInterruptedPostgresLogicalCandidateRuntime(authority)
	if err != nil {
		return noTarget, noPrior, storage, err
	}
	bound := executionplan.BoundBackingChange{Attempt: authority.Forward, Plan: authority.Plan, Runtime: runtime,
		ManagedEndpoint: authority.ManagedEndpoint, ManagedEndpointInput: authority.ManagedEndpointInput}
	if authority.ManagedEndpoint != nil {
		prior, err := executionplan.OpenManagedPostgresPredecessor(
			authority.Plan,
			*authority.ManagedEndpoint,
			priorRuntime,
		)
		if err != nil {
			return noTarget, noPrior, storage, err
		}
		if prior.Proxy.ContainerID == authority.Launch.GetContainerId() {
			return noTarget, noPrior, storage, invalidInterruptedPostgresCandidate()
		}
		bound.ManagedPredecessor, storage = &prior, prior.PrimaryStorage
	} else {
		prior, err := executionplan.OpenBackingInstancePredecessor(priorRuntime, authority.Plan, authority.Forward.Executor.HostID, volumeRoot)
		if err != nil {
			return noTarget, noPrior, storage, err
		}
		bound.Prior = &prior
	}
	target, prior, err := logicalPostgresTransferTarget(bound, volumeRoot)
	return target, prior, storage, err
}
