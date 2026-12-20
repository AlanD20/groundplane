package backingproxy

import (
	"context"
	"encoding/hex"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/ipam"
	"github.com/AlanD20/groundplane/internal/common/serviceproxy"
	"github.com/containerd/errdefs"
	"github.com/moby/moby/client"
)

// InspectMissingCandidateAddress verifies the unchanged proxy route and a
// pristine private bridge after the reviewed primary disappeared.
func (executor *Executor) InspectMissingCandidateAddress(ctx context.Context, plan backingchange.Plan,
	authority backingchange.ManagedEndpointAuthority, topology backingchange.ManagedPostgresTopology,
) (CandidateAddressObservation, error) {
	var zero CandidateAddressObservation
	if plan.PriorAbsence == nil || plan.PriorRuntime != nil {
		return zero, invalidCandidateAddress()
	}
	observed := CandidateAddressObservation{
		ProxyContainerID: topology.Proxy.ContainerID,
		ProxyStartedAt:   topology.Proxy.StartedAt,
		UpstreamDockerID: topology.UpstreamNetwork.DockerID,
		UpstreamSubnet:   topology.UpstreamSubnet,
		CandidateIP:      topology.SpareIP,
		ServingEpoch:     topology.Route.Generation,
		ConfigSHA256:     topology.ConfigSHA256,
		ObservedAt:       time.Now().UTC(),
	}
	if err := backingchange.ValidateManagedPostgresCandidateAddress(plan, authority, observed); err != nil {
		return zero, err
	}
	if err := executor.ObserveMissingPostgresTopology(ctx, topology); err != nil {
		return zero, err
	}
	observed.ObservedAt = time.Now().UTC()
	return observed, nil
}

// ObserveMissingPostgresTopology proves the exact proxy is still serving the
// original configuration and both the prior and spare addresses are vacant.
// The caller additionally owns the closed Backing Service storage census.
func (executor *Executor) ObserveMissingPostgresTopology(
	ctx context.Context,
	topology backingchange.ManagedPostgresTopology,
) error {
	return executor.observeMissingPostgresTopology(ctx, topology, nil)
}

func (executor *Executor) ObserveMissingDormantPostgresTopology(
	ctx context.Context,
	topology backingchange.ManagedPostgresTopology,
	candidateID string,
	verifyDormant func(context.Context) error,
) error {
	if !dockerID(candidateID) || candidateID == topology.Primary.ContainerID ||
		candidateID == topology.Proxy.ContainerID ||
		verifyDormant == nil {
		return invalidInstalledPostgresTopology()
	}
	return executor.observeMissingPostgresTopology(ctx, topology,
		&retainedPostgresBridgeConfig{dormantID: candidateID, verifyDormant: verifyDormant})
}

func (executor *Executor) observeMissingPostgresTopology(
	ctx context.Context,
	topology backingchange.ManagedPostgresTopology,
	dormant *retainedPostgresBridgeConfig,
) error {
	if ctx == nil || topology.Validate() != nil {
		return invalidInstalledPostgresTopology()
	}
	ctx, cancel := context.WithTimeout(ctx, observationLimit)
	defer cancel()
	selected := Selection{ProjectID: topology.Primary.ProjectID, EnvironmentID: topology.Primary.EnvironmentID,
		Proxy: Runtime(topology.Proxy), ConsumerNetwork: Network(topology.ConsumerNetwork),
		ConsumerEndpointID: topology.ConsumerEndpointID, ConsumerIP: topology.ConsumerIP,
		UpstreamNetwork: Network(topology.UpstreamNetwork)}
	if err := executor.attestMissingPostgresTopology(ctx, selected, topology, dormant); err != nil {
		return err
	}
	readback, err := executor.run(ctx, nil, []string{"container", "exec", topology.Proxy.ContainerID, "sh", "-ec",
		serviceproxy.EnvoyObservation})
	if err != nil {
		return err
	}
	defer clear(readback)
	digest, _ := hex.DecodeString(topology.ConfigSHA256)
	converged, err := serviceproxy.VerifyEnvoyObservation(readback, digest)
	if err != nil || !converged {
		return invalidInstalledPostgresTopology()
	}
	return executor.attestMissingPostgresTopology(ctx, selected, topology, dormant)
}

func (executor *Executor) attestMissingPostgresTopology(ctx context.Context, selected Selection,
	topology backingchange.ManagedPostgresTopology, dormant *retainedPostgresBridgeConfig,
) error {
	if err := executor.attestProxy(ctx, selected, topology.ServiceID); err != nil {
		return err
	}
	if _, err := executor.docker.ContainerInspect(ctx, topology.Primary.ContainerID, client.ContainerInspectOptions{}); !errdefs.IsNotFound(
		err,
	) {
		return invalidInstalledPostgresTopology()
	}
	bridge, err := executor.inspectNetwork(ctx, selected, selected.UpstreamNetwork, true)
	if err != nil {
		return err
	}
	if !bridge.EnableIPv4 || bridge.EnableIPv6 || bridge.Ingress || bridge.ConfigOnly ||
		bridge.IPAM.Driver != "default" ||
		len(bridge.IPAM.Options) != 0 ||
		len(bridge.IPAM.Config) != 1 ||
		len(bridge.Containers) != 1 {
		return invalidInstalledPostgresTopology()
	}
	ipamConfig := bridge.IPAM.Config[0]
	member := bridge.Containers[topology.Proxy.ContainerID]
	if ipamConfig.Subnet != topology.UpstreamSubnet || ipamConfig.Gateway != topology.UpstreamSubnet.Addr().Next() ||
		ipamConfig.IPRange.IsValid() || len(ipamConfig.AuxAddress) != 0 ||
		ipam.ValidateUsableIPv4(ipamConfig.Subnet, topology.Route.Upstream) != nil ||
		ipam.ValidateUsableIPv4(ipamConfig.Subnet, topology.SpareIP) != nil ||
		!validPrivateUpstreamMember(
			member,
			topology.UpstreamSubnet,
		) || member.EndpointID != topology.ProxyUpstreamEndpointID ||
		member.IPv4Address.Addr() != topology.ProxyUpstreamIP {
		return invalidInstalledPostgresTopology()
	}
	return executor.requireClosedCandidateAddress(ctx, selected, bridge, "", dormant)
}
