package backingfence

import (
	"context"
	"net/netip"
	"time"

	"github.com/moby/moby/client"
)

type PostgresRollbackStartedOriginal struct {
	Observation
	NetworkID  string
	EndpointID string
	Address    netip.Addr
}

// InspectPostgresRollbackStartedOriginal admits a new start epoch for the
// same retained container, under a previously committed rollback start grant.
func (executor *Executor) InspectPostgresRollbackStartedOriginal(
	ctx context.Context,
	target Target,
	networkID, dockerNetworkID string,
	admittedAt, priorFinish time.Time,
) (PostgresRollbackStartedOriginal, error) {
	return executor.inspectPostgresRollbackStartedOriginal(
		ctx,
		target,
		networkID,
		dockerNetworkID,
		admittedAt,
		priorFinish,
		false,
	)
}

// InspectPostgresRollbackRestoredRestartPolicy verifies the retained running
// generation with the exact restart policy from the sealed predecessor.
func (executor *Executor) InspectPostgresRollbackRestoredRestartPolicy(
	ctx context.Context,
	target Target,
	networkID, dockerNetworkID string,
	admittedAt, priorFinish time.Time,
) (PostgresRollbackStartedOriginal, error) {
	return executor.inspectPostgresRollbackStartedOriginal(
		ctx,
		target,
		networkID,
		dockerNetworkID,
		admittedAt,
		priorFinish,
		true,
	)
}

func (executor *Executor) inspectPostgresRollbackStartedOriginal(
	ctx context.Context,
	target Target,
	networkID, dockerNetworkID string,
	admittedAt, priorFinish time.Time, policyRestored bool,
) (PostgresRollbackStartedOriginal, error) {
	var zero PostgresRollbackStartedOriginal
	if ctx == nil || target.Engine != Postgres || priorFinish.Before(target.StartedAt) ||
		admittedAt.Before(priorFinish) {
		return zero, invalidRollbackFence()
	}
	volumeDir, err := validateTarget(executor.volumeRoot, target)
	if err != nil {
		return zero, err
	}
	result, err := executor.docker.ContainerInspect(ctx, target.ContainerID, client.ContainerInspectOptions{})
	if err != nil || ctx.Err() != nil {
		return zero, invalidRollbackFence()
	}
	entry := result.Container
	if entry.ID != target.ContainerID || entry.Image != target.ImageID || entry.Config == nil ||
		entry.HostConfig == nil || entry.State == nil || entry.State.OOMKilled || !sameRuntimeLabels(entry.Config.Labels, target) {
		return zero, invalidRollbackFence()
	}
	started, err := time.Parse(time.RFC3339Nano, entry.State.StartedAt)
	if err != nil || !started.After(admittedAt) {
		return zero, invalidRollbackFence()
	}
	target.StartedAt = started
	observed, err := inspectState(target, entry.State, entry.HostConfig.RestartPolicy)
	if err != nil || observed.Status != Running ||
		!postgresRollbackRestartMatches(entry.HostConfig.RestartPolicy, target.RestartPolicy, policyRestored) {
		return zero, invalidRollbackFence()
	}
	if err := executor.inspectVolume(ctx, target, volumeDir, entry.Mounts); err != nil {
		return zero, err
	}
	owner := AbsenceTarget{
		ProjectID:     target.ProjectID,
		EnvironmentID: target.EnvironmentID,
		ServiceID:     target.ServiceID,
	}
	consumer, err := executor.censusNetwork(ctx, owner, AbsenceNetwork{ID: networkID, DockerID: dockerNetworkID}, false)
	if err != nil || consumer.ID != dockerNetworkID || entry.NetworkSettings == nil {
		return zero, invalidRollbackFence()
	}
	endpoint := entry.NetworkSettings.Networks[consumer.Name]
	if endpoint == nil || !lowerHexID(endpoint.EndpointID) || !endpoint.IPAddress.Is4() ||
		endpoint.GlobalIPv6Address.IsValid() {
		return zero, invalidRollbackFence()
	}
	bound := DirectStartedCandidate{StartedAt: started, NetworkID: consumer.ID,
		EndpointID: endpoint.EndpointID, Address: endpoint.IPAddress, DormantCandidate: DormantCandidate{ContainerID: target.ContainerID}}
	if !activeDirectRuntime(entry, consumer, bound, target.ServiceID, priorFinish) {
		return zero, invalidRollbackFence()
	}
	return PostgresRollbackStartedOriginal{Observation: observed, NetworkID: consumer.ID,
		EndpointID: endpoint.EndpointID, Address: endpoint.IPAddress}, nil
}
