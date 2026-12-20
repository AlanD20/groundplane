package backingchange

import (
	"context"
	"encoding/hex"
	"slices"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
)

func (repository *Repository) openManagedPostgresFenceAbsence(ctx context.Context, ref AttemptRef, loaded snapshot,
	inputs InstanceInputs,
) (change.ManagedPostgresPredecessorAbsence, error) {
	var zero change.ManagedPostgresPredecessorAbsence
	plan := loaded.state.Plan
	authority, approved, _, err := repository.loadManagedEndpointAuthority(
		ctx,
		ref,
		loaded.view.Work.ReadRevision,
		loaded,
	)
	if err != nil {
		return zero, err
	}
	runtime, err := executionplan.OpenManagedPostgresPreparation(
		plan,
		authority,
		approved,
		ref.Executor.HostID,
		inputs.Runtime,
	)
	if err != nil {
		return zero, err
	}
	if len(inputs.PriorRuntime) != 0 {
		return zero, conflict("Managed PostgreSQL predecessor census has competing prior runtime authority")
	}
	return executionplan.OpenManagedPostgresPredecessorAbsenceFromVolumeDirectory(inputs.PriorAbsence, plan, authority,
		runtime.GetCompose().GetAuthorizedVolumeDir())
}

func validateManagedPostgresFenceAbsence(observed *PostgresFenceAbsence, scope change.ManagedPostgresPredecessorAbsence,
	candidate executionplan.DormantBackingCandidate,
) error {
	prior := scope.Topology
	if observed == nil || observed.ProjectID != prior.Primary.ProjectID ||
		observed.EnvironmentID != prior.Primary.EnvironmentID ||
		observed.ServiceID != prior.ServiceID ||
		observed.PriorContainerID != prior.Primary.ContainerID ||
		observed.ConsumerNetworkID != prior.ConsumerNetwork.ID ||
		observed.ConsumerDockerID != prior.ConsumerNetwork.DockerID ||
		observed.PrivateDockerID != prior.UpstreamNetwork.DockerID ||
		observed.InactiveProxyID != prior.Proxy.ContainerID ||
		observed.InactiveProxyEpoch != prior.Route.Generation ||
		observed.DormantCandidateID != candidate.ContainerID ||
		candidate.ContainerID == "" ||
		candidate.ContainerID == prior.Primary.ContainerID ||
		candidate.ContainerID == prior.Proxy.ContainerID ||
		!slices.Contains(observed.CheckedConsumerIDs, prior.Proxy.ContainerID) ||
		!scope.MatchesObservedVolumeIDs(observed.ObservedVolumeIDs, candidate.DataVolumeID) {
		return conflict(
			"Managed PostgreSQL predecessor census differs from the original proxy, private route or dormant candidate",
		)
	}
	previous := ""
	for _, id := range observed.CheckedConsumerIDs {
		digest, err := hex.DecodeString(id)
		if len(digest) != 32 || err != nil || hex.EncodeToString(digest) != id || id <= previous ||
			id == prior.Primary.ContainerID || id == candidate.ContainerID {
			return conflict("Managed PostgreSQL predecessor census contains an invalid consumer identity")
		}
		previous = id
	}
	return nil
}
