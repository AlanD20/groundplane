package backingchange

import (
	"context"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
)

// ReadPostgresFenceTarget resolves the request's container and start time
// against the reviewed predecessor. The separate admission transaction must
// still commit the grant and the authenticated execution guards.
func (repository *Repository) ReadPostgresFenceTarget(
	ctx context.Context,
	ref AttemptRef,
	revision int64,
) (change.FenceTarget, error) {
	loaded, err := repository.load(ctx, ref, revision)
	if err != nil {
		return change.FenceTarget{}, err
	}
	inputs, _, err := repository.readInstanceGrantInputs(ctx, ref, revision, loaded, 2)
	if err != nil {
		return change.FenceTarget{}, err
	}
	defer clearInterruptedPostgresServingInputs(inputs)
	target, _, err := repository.openPostgresPresentFenceTarget(ctx, ref, revision, loaded, inputs)
	return target, err
}

func (repository *Repository) openPostgresPresentFenceTarget(ctx context.Context, ref AttemptRef, revision int64,
	loaded snapshot, inputs InstanceInputs,
) (change.FenceTarget, change.PostgresStorageIdentity, error) {
	var zero change.FenceTarget
	var noStorage change.PostgresStorageIdentity
	plan := loaded.state.Plan
	if plan.Mode == change.Managed {
		authority, _, _, err := repository.loadManagedEndpointAuthority(ctx, ref, revision, loaded)
		if err != nil {
			return zero, noStorage, err
		}
		original, err := executionplan.OpenManagedPostgresPredecessor(plan, authority, inputs.PriorRuntime)
		if err != nil {
			return zero, noStorage, err
		}
		if plan.Operation == change.ReplaceWithDatabase &&
			(inputs.ReplacementCatalog == nil || inputs.ReplacementCatalog.Storage != original.PrimaryStorage) {
			return zero, noStorage, conflict(
				"PostgreSQL predecessor storage differs from the reviewed database inventory",
			)
		}
		return original.Primary, original.PrimaryStorage, nil
	}
	runtime, err := executionplan.OpenBackingInstanceRuntime(inputs.Runtime, plan)
	if err != nil {
		return zero, noStorage, err
	}
	prior, err := executionplan.OpenBackingInstancePredecessorFromVolumeDirectory(inputs.PriorRuntime,
		plan, ref.Executor.HostID, runtime.GetCompose().GetAuthorizedVolumeDir())
	if err != nil {
		return zero, noStorage, err
	}
	if prior == nil || prior.Target.Engine != change.Postgres || prior.ServingRevision >= loaded.stateRevision {
		return zero, noStorage, conflict("PostgreSQL predecessor action differs from the sealed prior runtime")
	}
	if plan.Operation == change.ReplaceWithDatabase {
		catalog := inputs.ReplacementCatalog
		if catalog == nil || catalog.Target.Predecessor != *prior || !catalog.Storage.Valid() {
			return zero, noStorage, conflict(
				"PostgreSQL predecessor storage differs from the reviewed database inventory",
			)
		}
		return prior.Target, catalog.Storage, nil
	}
	return prior.Target, noStorage, nil
}
