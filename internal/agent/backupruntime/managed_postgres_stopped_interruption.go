package backupruntime

import (
	"context"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/infra/docker/backingfence"
	"github.com/AlanD20/groundplane/internal/infra/docker/backingproxy"
	"github.com/AlanD20/groundplane/internal/infra/docker/composehelper"
	"github.com/AlanD20/groundplane/internal/infra/docker/pginstancebackup"
)

func openManagedStoppedPostgresTarget(authority InterruptedStoppedPostgresAuthority, volumeRoot, helperID string,
) (pginstancebackup.RestoreCandidateVolumeTarget, backingchange.ManagedPostgresTopology, error) {
	var zeroTarget pginstancebackup.RestoreCandidateVolumeTarget
	var zeroOriginal backingchange.ManagedPostgresTopology
	exact := authority.InterruptedPostgresCandidateAuthority
	if exact.ManagedEndpoint == nil {
		return zeroTarget, zeroOriginal, invalidInterruptedPostgresCandidate()
	}
	runtime, err := executionplan.OpenManagedPostgresPreparation(
		exact.Plan,
		*exact.ManagedEndpoint,
		exact.ManagedEndpointInput,
		exact.Forward.Executor.HostID,
		exact.RuntimeInput,
	)
	if err != nil {
		return zeroTarget, zeroOriginal, err
	}
	prior, err := executionplan.OpenManagedPostgresRestorePrior(
		authority.PriorRuntime,
		authority.PriorAbsence,
		exact.Plan,
		*exact.ManagedEndpoint,
		runtime.GetCompose().GetAuthorizedVolumeDir(),
	)
	if err != nil {
		return zeroTarget, zeroOriginal, err
	}
	original := prior.Topology
	if original.Primary.ContainerID == helperID || original.Proxy.ContainerID == helperID {
		return zeroTarget, zeroOriginal, invalidInterruptedPostgresCandidate()
	}
	bound := executionplan.BoundBackingChange{
		Attempt: exact.Forward, Plan: exact.Plan, Runtime: runtime, ManagedEndpoint: exact.ManagedEndpoint,
		ManagedEndpointInput: exact.ManagedEndpointInput, ManagedPredecessorAbsence: prior.Absence,
	}
	if prior.Absence == nil {
		bound.ManagedPredecessor = &original
	}
	target, err := managedPostgresCandidateTransferTarget(bound, volumeRoot)
	return target, original, err
}

func managedStoppedPostgresOriginalCheck(engine *backingfence.Executor, proxy *backingproxy.Executor,
	original backingchange.ManagedPostgresTopology, volumeRoot string, requireVacantAddress, missing bool,
) func(context.Context) error {
	topology := original
	topology.ObservedAt = time.Time{}
	return func(ctx context.Context) error {
		if missing {
			observed, err := engine.Inspect(ctx, original.Primary)
			if err != nil {
				return err
			}
			if observed.Status != backingfence.Absent || observed.ContainerID != original.Primary.ContainerID {
				return invalidInterruptedPostgresCandidate()
			}
			if requireVacantAddress {
				return proxy.ObserveMissingPostgresTopology(ctx, original)
			}
			// The placement retirement rechecks the exact proxy route while
			// comparing pre- and post-removal custody of the dormant candidate.
			return ctx.Err()
		}
		return requireManagedStoppedPostgresOriginal(ctx, original,
			func(ctx context.Context) (backingfence.Observation, backingchange.PostgresStorageIdentity, error) {
				runtime, err := engine.Inspect(ctx, original.Primary)
				if err != nil {
					return backingfence.Observation{}, backingchange.PostgresStorageIdentity{}, err
				}
				storage, err := composehelper.InspectPostgresRetainedData(ctx, volumeRoot, original.Primary)
				return runtime, backingchange.PostgresStorageIdentity{Device: storage.Device, Inode: storage.Inode}, err
			}, func(ctx context.Context) error {
				if !requireVacantAddress {
					// Placement retirement brackets each effect with its own
					// route census inside the captured dormant topology.
					return ctx.Err()
				}
				raw, err := proxy.ObserveInstalledPostgresTopology(ctx, topology)
				clear(raw)
				return err
			})
	}
}

func requireManagedStoppedPostgresOriginal(ctx context.Context, original backingchange.ManagedPostgresTopology,
	read func(context.Context) (backingfence.Observation, backingchange.PostgresStorageIdentity, error),
	route func(context.Context) error,
) error {
	before, storage, err := read(ctx)
	if err != nil {
		return err
	}
	// The engine already rejects enabled policies that differ from the
	// captured name. An empty legacy name can read back empty or "no".
	policy := original.Primary.RestartPolicy.Name
	if before.Status != backingfence.Running || before.ContainerID != original.Primary.ContainerID ||
		!before.StartedAt.Equal(
			original.Primary.StartedAt,
		) || policy != "" && before.RestartDisabled != (policy == "no") ||
		storage != original.PrimaryStorage {
		return invalidInterruptedPostgresCandidate()
	}
	if err := route(ctx); err != nil {
		return err
	}
	after, retained, err := read(ctx)
	if err != nil {
		return err
	}
	if before != after || storage != retained {
		return invalidInterruptedPostgresCandidate()
	}
	return ctx.Err()
}
