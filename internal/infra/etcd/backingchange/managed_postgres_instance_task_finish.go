package backingchange

import (
	"context"

	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/backingservices"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"google.golang.org/protobuf/proto"
)

// Reopen immutable evidence at the finish revision. The live installation and
// applied projection are written with this Work but may advance before final
// Task settlement. The co-committed promotion preserves that applied lineage.
func (repository *Repository) prepareManagedPostgresInstanceTaskFinish(ctx context.Context, ref AttemptRef,
	loaded snapshot,
) (workqueue.Change, error) {
	view, plan := loaded.view, loaded.state.Plan
	revision := view.Work.ReadRevision
	inputs, inputGuards, err := repository.readSealedManagedPostgresInstanceInputs(ctx, ref, revision, loaded)
	if err != nil {
		return workqueue.Change{}, err
	}
	defer clearInterruptedPostgresServingInputs(inputs)
	authority, approved, authorityGuard, err := repository.loadManagedEndpointAuthority(ctx, ref, revision, loaded)
	if err != nil {
		return workqueue.Change{}, err
	}
	runtime, err := executionplan.OpenManagedPostgresPreparation(
		plan,
		authority,
		approved,
		ref.Executor.HostID,
		inputs.Runtime,
	)
	if err != nil {
		return workqueue.Change{}, err
	}
	prior, err := executionplan.OpenManagedPostgresRestorePrior(
		inputs.PriorRuntime,
		inputs.PriorAbsence,
		plan,
		authority,
		runtime.GetCompose().GetAuthorizedVolumeDir(),
	)
	if err != nil {
		return workqueue.Change{}, err
	}
	endpoint, err := repository.readManagedPostgresCommittedEndpoint(ctx, ref, revision, loaded)
	if err != nil {
		return workqueue.Change{}, err
	}
	promotion, err := backingservices.ReadManagedPostgresTerminalPromotion(
		ctx,
		repository.store,
		plan.BackingProject,
		view.Attempt,
		revision,
	)
	if err != nil {
		return workqueue.Change{}, err
	}
	restart, _, err := repository.readManagedPostgresRestartPolicy(ctx, ref, loaded)
	if err != nil {
		return workqueue.Change{}, err
	}
	var priorReference workexecution.Input
	if prior.Absence != nil {
		priorReference = prior.Absence.Installation
	} else {
		priorReference = *plan.PriorRuntime
	}
	artifact, err := (proto.MarshalOptions{Deterministic: true}).Marshal(runtime.GetCompose())
	defer clear(artifact)
	if err != nil || promotion.Previous.Topology != prior.Topology || promotion.Previous.Reference != priorReference ||
		promotion.Previous.Revision >= loaded.state.LockRevision || promotion.Authority != authority || promotion.Switch != endpoint.report ||
		promotion.SwitchRevision != endpoint.guard.ModRevision || promotion.ServingRevision != loaded.stateRevision ||
		restart.Receipt == nil || promotion.RestartRevision != restart.ReceiptRevision || promotion.RestartProof != restart.ReceiptProof ||
		promotion.Topology.Primary.RestartPolicy != restart.Basis.Policy ||
		promotion.Topology.PrimaryArtifactID != runtime.GetCompose().GetArtifactId() ||
		promotion.Topology.PrimaryArtifactSHA256 != managedRollbackArtifactSHA(artifact) {
		return workqueue.Change{}, conflict(
			"Managed PostgreSQL restore terminal publication differs from its reviewed promotion",
		)
	}
	guards, err := JoinPostgresCredentialReadConditions(
		inputGuards,
		endpoint.guards,
		restart.Conditions,
		[]keyvalue.Condition{authorityGuard, promotion.Condition},
	)
	if err != nil {
		return workqueue.Change{}, err
	}
	return repository.preparePostgresInstanceTaskFinish(ctx, ref, loaded, inputs, runtime, guards)
}
