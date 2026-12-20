package backingfence

import (
	"context"
	"encoding/hex"
	"slices"

	"github.com/moby/moby/api/types/container"
	"github.com/moby/moby/client"
)

// InspectPostgresRollbackCandidate closes the exact accepted container and
// endpoint scope with a native Docker read. A stopped candidate must have
// relinquished its active attachment to the same owned consumer network.
func (executor *Executor) InspectPostgresRollbackCandidate(
	ctx context.Context,
	target Target,
	accepted DirectStartedCandidate,
	networkID string,
	stopped bool,
) (Observation, error) {
	var zero Observation
	owner := AbsenceTarget{
		ProjectID:     target.ProjectID,
		EnvironmentID: target.EnvironmentID,
		ServiceID:     target.ServiceID,
	}
	owner.ConsumerNetwork = AbsenceNetwork{ID: networkID, DockerID: accepted.NetworkID}
	bound := accepted.DormantCandidate
	if ctx == nil || target.Engine != Postgres || !validDirectCensusCandidate(owner, bound) ||
		bound.ContainerID != target.ContainerID || bound.ImageID != target.ImageID ||
		bound.ComposeName != target.ComposeName || bound.AppliedPlanID != target.AppliedPlanID ||
		bound.RenderGeneration != target.RenderGeneration || bound.Volume.ID != target.DataVolumeID || bound.Volume.Key != target.DataVolumeKey ||
		!accepted.StartedAt.Equal(target.StartedAt) {
		return zero, invalidRollbackFence()
	}
	observed, err := executor.Inspect(ctx, target)
	if err != nil {
		return zero, err
	}
	if stopped && (observed.Status != Exited || !observed.Fenced() || observed.ExitCode != 0) ||
		!stopped && observed.Status != Running {
		return zero, invalidRollbackFence()
	}
	consumer, err := executor.censusNetwork(ctx, owner, owner.ConsumerNetwork, false)
	if err != nil {
		return zero, err
	}
	result, err := executor.docker.ContainerInspect(ctx, target.ContainerID, client.ContainerInspectOptions{})
	if err != nil {
		return zero, err
	}
	entry := result.Container
	if consumer.ID != accepted.NetworkID || entry.ID != target.ContainerID || entry.Image != target.ImageID ||
		entry.Config == nil || entry.HostConfig == nil || entry.State == nil || entry.RestartCount != 0 ||
		entry.State.OOMKilled || !sameRuntimeLabels(entry.Config.Labels, target) ||
		entry.Config.Labels["com.docker.compose.config-hash"] != hex.EncodeToString(bound.ConfigSHA256[:]) {
		return zero, invalidRollbackFence()
	}
	if !stopped {
		if !activeDirectCandidate(entry, consumer, accepted, target.ServiceID) {
			return zero, invalidRollbackFence()
		}
		return observed, nil
	}
	final, err := inspectState(target, entry.State, entry.HostConfig.RestartPolicy)
	_, attached := consumer.Containers[entry.ID]
	if err != nil || final != observed || attached || !inactiveDormantCandidateNetwork(entry, consumer) {
		return zero, invalidRollbackFence()
	}
	return final, nil
}

func (executor *Executor) RequirePostgresRollbackMembers(ctx context.Context, original, candidate Target) error {
	if ctx == nil || original.Validate() != nil || candidate.Validate() != nil ||
		original.ProjectID != candidate.ProjectID || original.EnvironmentID != candidate.EnvironmentID ||
		original.ServiceID != candidate.ServiceID || original.ContainerID == candidate.ContainerID {
		return invalidRollbackFence()
	}
	members, err := executor.docker.ContainerList(ctx, client.ContainerListOptions{All: true, Limit: 3,
		Filters: client.Filters{}.Add("label", "com.groundplane.managed=true").
			Add("label", "com.groundplane.kind=service").
			Add("label", "com.groundplane.environment-id="+candidate.EnvironmentID).
			Add("label", "com.groundplane.service-id="+candidate.ServiceID)})
	if err != nil {
		return err
	}
	if len(members.Items) != 2 || !slices.ContainsFunc(members.Items, func(item container.Summary) bool {
		return item.ID == original.ContainerID && sameRuntimeLabels(item.Labels, original)
	}) || !slices.ContainsFunc(members.Items, func(item container.Summary) bool {
		return item.ID == candidate.ContainerID && sameRuntimeLabels(item.Labels, candidate)
	}) {
		return invalidRollbackFence()
	}
	return nil
}
