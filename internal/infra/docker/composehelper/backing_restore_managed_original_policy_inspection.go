package composehelper

import (
	"context"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/infra/docker/backingfence"
)

func inspectManagedPostgresRecoveryOriginalPolicy(ctx context.Context, host managedPostgresRecoveryOriginalHost,
	input ManagedPostgresRecoveryOriginalPolicyInput,
) (ManagedPostgresRecoveryOriginalPolicyObservation, error) {
	var zero ManagedPostgresRecoveryOriginalPolicyObservation
	topology := input.Running.Topology
	topology.ObservedAt = time.Time{} // the proxy observer attests fresh inputs only
	policy, err := inspectManagedPostgresRecoveryPolicyPrimary(ctx, host, topology)
	if err != nil {
		return zero, err
	}
	topology.Primary.RestartPolicy = policy
	if err := host.attestPrimaryArtifact(ctx, topology); err != nil {
		return zero, err
	}
	if err := host.attestCandidateAbsence(ctx); err != nil {
		return zero, err
	}
	raw, err := host.proxy.ObserveInstalledPostgresTopology(ctx, topology)
	if err != nil {
		return zero, err
	}
	defer clear(raw)
	postgres, err := probeServingPostgresRestore(ctx, host.commands, StartedPostgresRestore{
		Prepared:  executionplan.DormantBackingCandidate{ContainerID: topology.Primary.ContainerID},
		StartedAt: topology.Primary.StartedAt, Address: topology.Route.Upstream.String(),
	})
	if err != nil {
		return zero, err
	}
	if postgres.ServerVersion != input.Running.ServerVersion ||
		!postgres.PostmasterStartedAt.Equal(input.Running.PostmasterStartedAt) {
		return zero, invalidManagedPostgresRecoveryOriginalPolicy()
	}
	if err := host.attestCandidateAbsence(ctx); err != nil {
		return zero, err
	}
	if err := host.attestPrimaryArtifact(ctx, topology); err != nil {
		return zero, err
	}
	confirmed, err := inspectManagedPostgresRecoveryPolicyPrimary(ctx, host, topology)
	if err != nil {
		return zero, err
	}
	if confirmed != policy || ctx.Err() != nil {
		return zero, invalidManagedPostgresRecoveryOriginalPolicy()
	}
	topology.ObservedAt = time.Now().UTC()
	proof, err := backingchange.CaptureManagedPostgresInstallationEvidence(
		topology,
		input.Original.Retirement.Forward.Input.ID,
		raw,
	)
	if err != nil {
		return zero, err
	}
	return ManagedPostgresRecoveryOriginalPolicyObservation{RunningRevision: input.RunningRevision,
		Actor: input.Actor, Topology: topology, Evidence: proof, ServerVersion: postgres.ServerVersion,
		PostmasterStartedAt: postgres.PostmasterStartedAt}, nil
}

func inspectManagedPostgresRecoveryPolicyPrimary(ctx context.Context, host managedPostgresRecoveryOriginalHost,
	topology backingchange.ManagedPostgresTopology,
) (backingchange.RestartPolicy, error) {
	var zero backingchange.RestartPolicy
	target := topology.Primary
	actual, err := readManagedPostgresStartedContainer(ctx, host.commands, target.ContainerID)
	if err != nil {
		return zero, err
	}
	policy := backingchange.RestartPolicy{Name: actual.RestartName, MaximumRetryCount: actual.RestartCount}
	disabled := backingchange.RestartPolicy{Name: "no"}
	state, endpoint := actual.State, actual.Networks[host.spec.network]
	if actual.ID != target.ContainerID || actual.Image != target.ImageID || state == nil || state.Status != "running" ||
		!state.Running ||
		state.Paused ||
		state.Restarting ||
		state.Dead ||
		state.OOMKilled ||
		state.PID <= 0 ||
		state.Health == nil ||
		state.Health.Status != "healthy" ||
		state.ExitCode != 0 ||
		!state.StartedAt.Equal(target.StartedAt) ||
		!host.recoveredPrimaryExitMatches(state.FinishedAt, state.StartedAt) ||
		actual.Privileged ||
		actual.PublishAllPorts ||
		len(actual.Bindings) != 0 ||
		len(actual.Networks) != 1 ||
		actual.Network != host.spec.network && actual.Network != topology.UpstreamNetwork.DockerID ||
		!validOwnedNetworkID(actual.SandboxID) ||
		actual.SandboxKey == "" ||
		endpoint == nil ||
		endpoint.IPAMConfig == nil ||
		endpoint.NetworkID != topology.UpstreamNetwork.DockerID ||
		endpoint.EndpointID != topology.PrimaryEndpointID ||
		endpoint.IPAddress != topology.Route.Upstream.String() ||
		endpoint.IPAMConfig.IPv4Address != endpoint.IPAddress ||
		endpoint.GlobalIPv6Address != "" ||
		endpoint.IPAMConfig.IPv6Address != "" ||
		len(endpoint.IPAMConfig.LinkLocalIPs) != 0 ||
		policy != disabled && policy != host.topology.Primary.RestartPolicy {
		return zero, invalidManagedPostgresRecoveryOriginalPolicy()
	}
	for _, bindings := range actual.Ports {
		if len(bindings) != 0 {
			return zero, invalidManagedPostgresRecoveryOriginalPolicy()
		}
	}
	target.RestartPolicy = policy
	seen, err := host.fence.Inspect(ctx, target)
	if err != nil {
		return zero, err
	}
	if seen.Status != backingfence.Running || seen.ContainerID != target.ContainerID ||
		!seen.StartedAt.Equal(target.StartedAt) ||
		seen.RestartDisabled != (policy == disabled) {
		return zero, invalidManagedPostgresRecoveryOriginalPolicy()
	}
	return policy, nil
}
