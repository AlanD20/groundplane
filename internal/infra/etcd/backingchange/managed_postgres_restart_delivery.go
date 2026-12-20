package backingchange

import (
	"context"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
)

type ManagedPostgresRestartDelivery struct {
	Forward         workexecution.Attempt
	Plan            change.Plan
	Cutover         change.Cutover
	Endpoint        change.ManagedEndpointAuthority
	Switch          change.ManagedEndpointSwitchReport
	SwitchRevision  int64
	StartDispatch   int64
	Basis           ManagedPostgresRestartBasis
	ReceiptRevision int64
	ReceiptProof    workexecution.Input
	Inputs          InstanceInputs
	Conditions      []keyvalue.Condition
}

// ReadManagedPostgresRestartDelivery reopens the exact verified process for
// the same-host Agent. It authorizes inspection only. Any policy write still
// needs the separately committed action and the Agent's fresh observation.
func (repository *Repository) ReadManagedPostgresRestartDelivery(ctx context.Context, ref AttemptRef, revision int64,
	actor workexecution.Identity,
) (ManagedPostgresRestartDelivery, error) {
	var zero ManagedPostgresRestartDelivery
	loaded, err := repository.load(ctx, ref, revision)
	if err != nil {
		return zero, err
	}
	state, _, err := repository.readManagedPostgresRestartPolicy(ctx, ref, loaded)
	if err != nil {
		return zero, err
	}
	guards, err := repository.readManagedPostgresRestartActorGuards(ctx, ref, loaded, actor, state.Conditions)
	if err != nil {
		return zero, err
	}
	start, startGuards, err := repository.readPostgresStartedObservation(
		ctx,
		ref,
		revision,
		loaded.state.Cutover.Receipts[3],
	)
	if err != nil {
		return zero, err
	}
	authority, approved, authorityGuard, err := repository.loadManagedEndpointAuthority(ctx, ref, revision, loaded)
	if err != nil {
		return zero, err
	}
	if start.Started != state.Basis.Serving.Candidate ||
		approved != state.Basis.EndpointInput {
		return zero, invalidManagedPostgresRestartPolicy()
	}
	guards, err = JoinPostgresCredentialReadConditions(guards, startGuards, []keyvalue.Condition{authorityGuard})
	if err != nil {
		return zero, err
	}
	inputs, inputGuards, err := repository.readSealedManagedPostgresInstanceInputs(ctx, ref, revision, loaded)
	if err != nil {
		return zero, err
	}
	guards, err = JoinPostgresCredentialReadConditions(guards, inputGuards)
	if err != nil {
		clearInterruptedPostgresServingInputs(inputs)
		return zero, err
	}
	return ManagedPostgresRestartDelivery{
		Forward: loaded.view.Attempt.Attempt, Plan: loaded.state.Plan, Cutover: loaded.state.Cutover,
		Endpoint: authority, Switch: state.Switch, SwitchRevision: state.SwitchRevision, StartDispatch: start.DispatchRevision,
		Basis: state.Basis, ReceiptRevision: state.ReceiptRevision, ReceiptProof: state.ReceiptProof, Inputs: inputs, Conditions: guards,
	}, nil
}
