package backingproxy

import (
	"context"
	"encoding/hex"
	"net/netip"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/ipam"
	"github.com/AlanD20/groundplane/internal/common/serviceobservation"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/moby/moby/api/types/network"
	"github.com/moby/moby/client"
)

type CandidateAddressObservation = backingchange.ManagedPostgresCandidateAddressObservation

const checkManagedSwitchTools = "command -v flock >/dev/null; command -v mktemp >/dev/null"

// InspectCandidateAddress attests the exact stable listener and vacant private
// address without starting a workload or changing a route. The enclosing
// Agent must hold the backing lifecycle claim through candidate creation.
// The serving upstream member is observed only to establish network occupancy.
func (executor *Executor) InspectCandidateAddress(ctx context.Context, plan backingchange.Plan,
	authority backingchange.ManagedEndpointAuthority,
) (CandidateAddressObservation, error) {
	var zero CandidateAddressObservation
	if ctx == nil ||
		(plan.Operation != backingchange.RestoreInstance && plan.Operation != backingchange.ReplaceWithDatabase) ||
		authority.Transition.Port != 5432 {
		return zero, invalidCandidateAddress()
	}
	if _, err := authority.Reference(plan); err != nil {
		return zero, err
	}
	ctx, cancel := context.WithTimeout(ctx, observationLimit)
	defer cancel()
	selected := Selection{
		ProjectID:          plan.BackingProject,
		EnvironmentID:      plan.Environment,
		Proxy:              Runtime(authority.Proxy),
		ConsumerNetwork:    Network(authority.ConsumerNetwork),
		ConsumerEndpointID: authority.ConsumerEndpointID,
		ConsumerIP:         authority.ConsumerIP,
		UpstreamNetwork:    Network(authority.UpstreamNetwork),
	}
	transition := authority.Transition
	sealed, err := transition.Seal()
	if err != nil {
		return zero, err
	}
	first, err := executor.readPrivateUpstream(
		ctx,
		selected,
		transition.Before.Upstream,
		transition.After.Upstream,
		nil,
	)
	if err != nil {
		return zero, err
	}
	current, err := executor.observe(ctx, selected, transition, sealed)
	if err != nil {
		return zero, err
	}
	if !current.Converged(transition.Before.Generation) {
		return zero, invalidCandidateAddress()
	}
	output, err := executor.run(
		ctx,
		nil,
		[]string{
			"container",
			"exec",
			"--user",
			"envoy",
			selected.Proxy.ContainerID,
			"sh",
			"-ec",
			checkManagedSwitchTools,
		},
	)
	clear(output)
	if err != nil {
		return zero, errs.New(
			errs.KindStateConflict,
			"Managed PostgreSQL proxy is missing the tools required to switch routes safely",
		)
	}
	last, err := executor.readPrivateUpstream(ctx, selected, transition.Before.Upstream, transition.After.Upstream, nil)
	if err != nil {
		return zero, err
	}
	if first != last || ctx.Err() != nil {
		return zero, invalidCandidateAddress()
	}
	digest := sealed.BeforeDigest()
	return CandidateAddressObservation{
		ProxyContainerID: authority.Proxy.ContainerID, ProxyStartedAt: authority.Proxy.StartedAt,
		UpstreamDockerID: authority.UpstreamNetwork.DockerID, UpstreamSubnet: last.subnet,
		CandidateIP: transition.After.Upstream, ServingEpoch: transition.Before.Generation,
		ConfigSHA256: hex.EncodeToString(digest[:]), ObservedAt: time.Now().UTC(),
	}, nil
}

type candidateAddressCensus struct {
	subnet          netip.Prefix
	proxyEndpoint   string
	proxyAddress    netip.Addr
	servingID       string
	servingEndpoint string
}

func (executor *Executor) readPrivateUpstream(ctx context.Context, selected Selection, before, candidate netip.Addr,
	retained *retainedPostgresBridgeConfig,
) (candidateAddressCensus, error) {
	var zero candidateAddressCensus
	upstream, err := executor.inspectNetwork(ctx, selected, selected.UpstreamNetwork, true)
	if err != nil {
		return zero, err
	}
	if !upstream.EnableIPv4 || upstream.EnableIPv6 || upstream.Ingress || upstream.ConfigOnly ||
		upstream.IPAM.Driver != "default" || len(upstream.IPAM.Options) != 0 || len(upstream.IPAM.Config) != 1 ||
		len(upstream.Containers) != 2 {
		return zero, invalidCandidateAddress()
	}
	config := upstream.IPAM.Config[0]
	if config.Gateway != config.Subnet.Addr().Next() || config.IPRange.IsValid() || len(config.AuxAddress) != 0 ||
		ipam.ValidateUsableIPv4(
			config.Subnet,
			before,
		) != nil || ipam.ValidateUsableIPv4(config.Subnet, candidate) != nil {
		return zero, invalidCandidateAddress()
	}
	proxy, exists := upstream.Containers[selected.Proxy.ContainerID]
	proxyAddress := proxy.IPv4Address.Addr()
	if !exists || !validPrivateUpstreamMember(proxy, config.Subnet) || proxyAddress == candidate ||
		proxyAddress == before {
		return zero, invalidCandidateAddress()
	}
	for id, member := range upstream.Containers {
		if id == selected.Proxy.ContainerID {
			continue
		}
		if !dockerID(id) || !validPrivateUpstreamMember(member, config.Subnet) || member.IPv4Address.Addr() != before ||
			member.EndpointID == proxy.EndpointID {
			return zero, invalidCandidateAddress()
		}
		if err := executor.requireClosedCandidateAddress(ctx, selected, upstream, id, retained); err != nil {
			return zero, err
		}
		return candidateAddressCensus{
			subnet:          config.Subnet,
			proxyEndpoint:   proxy.EndpointID,
			proxyAddress:    proxyAddress,
			servingID:       id,
			servingEndpoint: member.EndpointID,
		}, nil
	}
	return zero, invalidCandidateAddress()
}

func validPrivateUpstreamMember(member network.EndpointResource, subnet netip.Prefix) bool {
	return dockerID(member.EndpointID) && !member.IPv6Address.IsValid() && member.IPv4Address.Masked() == subnet &&
		ipam.ValidateUsableIPv4(subnet, member.IPv4Address.Addr()) == nil
}

// Check both actual bridge members and persisted container attachments. A
// detached or stopped container can still name this bridge in its settings.
func (executor *Executor) requireClosedCandidateAddress(
	ctx context.Context,
	selected Selection,
	upstream network.Inspect,
	servingID string,
	retained *retainedPostgresBridgeConfig,
) error {
	proxyID := selected.Proxy.ContainerID
	listed, err := executor.docker.ContainerList(
		ctx,
		client.ContainerListOptions{All: true, Limit: serviceobservation.MaximumContainers + 1},
	)
	if err != nil || len(listed.Items) > serviceobservation.MaximumContainers {
		return invalidCandidateAddress()
	}
	seen := make(map[string]bool, len(listed.Items))
	for _, entry := range listed.Items {
		if !dockerID(entry.ID) || seen[entry.ID] {
			return invalidCandidateAddress()
		}
		seen[entry.ID] = true
		if retained != nil && entry.ID == retained.containerID() {
			if err := executor.attestInactivePostgresBridgeConfig(ctx, selected, upstream, *retained); err != nil {
				return err
			}
			continue
		}
		ownedPeer := entry.ID == proxyID || entry.ID == servingID
		if !ownedPeer &&
			(entry.HostConfig.NetworkMode == upstream.Name || entry.HostConfig.NetworkMode == upstream.ID) {
			return invalidCandidateAddress()
		}
		attached := false
		if entry.NetworkSettings != nil {
			for name, endpoint := range entry.NetworkSettings.Networks {
				if name != upstream.Name && (endpoint == nil || endpoint.NetworkID != upstream.ID) {
					continue
				}
				if !ownedPeer || attached || name != upstream.Name || !matchesEndpoint(upstream, entry.ID, endpoint) ||
					endpoint.GlobalIPv6Address.IsValid() || foreignPrivateAddress(endpoint) {
					return invalidCandidateAddress()
				}
				attached = true
			}
		}
		if attached != ownedPeer {
			return invalidCandidateAddress()
		}
	}
	if !seen[proxyID] || servingID != "" && !seen[servingID] || retained != nil && !seen[retained.containerID()] {
		return invalidCandidateAddress()
	}
	return ctx.Err()
}

func foreignPrivateAddress(endpoint *network.EndpointSettings) bool {
	config := endpoint.IPAMConfig
	return config != nil && (config.IPv6Address.IsValid() || len(config.LinkLocalIPs) != 0 ||
		config.IPv4Address.IsValid() && config.IPv4Address != endpoint.IPAddress)
}

func invalidCandidateAddress() error {
	return errs.New(
		errs.KindStateConflict,
		"Managed PostgreSQL requires its original stable route and vacant reserved address on the owned private bridge",
	)
}
