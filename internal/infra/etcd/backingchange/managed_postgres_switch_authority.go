package backingchange

import (
	"context"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
)

// Require the original committed start and the same reviewed consumer
// generations that the isolated candidate successfully reconciled.
func (repository *Repository) readManagedPostgresSwitchAuthority(ctx context.Context, ref AttemptRef, revision int64,
	loaded snapshot, inputs InstanceInputs,
) ([]keyvalue.Condition, error) {
	plan, cutover := loaded.state.Plan, loaded.state.Cutover
	enabled, accepted := executionplan.StartedPostgresAssignmentReceipt(plan, cutover)
	if plan.Mode != change.Managed || !accepted {
		return nil, invalidManagedEndpointSwitch()
	}
	start, startGuards, err := repository.readPostgresStartedObservation(ctx, ref, revision, enabled)
	if err != nil {
		return nil, err
	}
	authority, approval, authorityGuard, err := repository.loadManagedEndpointAuthority(ctx, ref, revision, loaded)
	if err != nil {
		return nil, err
	}
	runtime, err := executionplan.OpenManagedPostgresPreparation(
		plan,
		authority,
		approval,
		ref.Executor.HostID,
		inputs.Runtime,
	)
	if err != nil {
		return nil, err
	}
	prior, err := executionplan.OpenManagedPostgresRestorePrior(
		inputs.PriorRuntime,
		inputs.PriorAbsence,
		plan,
		authority,
		runtime.GetCompose().GetAuthorizedVolumeDir(),
	)
	if err != nil {
		return nil, err
	}
	if executionplan.ValidateManagedPostgresCandidateNetwork(start.Started, authority) != nil ||
		start.Started.EndpointID == prior.Topology.PrimaryEndpointID || start.Started.EndpointID == prior.Topology.ProxyUpstreamEndpointID {
		return nil, invalidManagedEndpointSwitch()
	}
	access, err := repository.readInstancePostgresProofAccess(ctx, plan, inputs, revision)
	if err != nil {
		return nil, err
	}
	defer access.Clear()
	_, proof, basis, err := repository.readVerifiedPostgresCandidateBasis(ctx, ref, revision, loaded)
	if err != nil {
		return nil, err
	}
	if proof.ConsumerCount != len(access.Consumers) || proof.CredentialsVerified != len(access.Credentials) {
		return nil, conflict("Managed PostgreSQL endpoint switch lacks the complete current credential proof")
	}
	return JoinPostgresCredentialReadConditions(
		startGuards,
		[]keyvalue.Condition{authorityGuard},
		basis,
		access.Conditions,
	)
}
