package backingproxy

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"net/netip"
	"slices"
	"strings"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/backingendpoint"
	"github.com/AlanD20/groundplane/internal/common/backingprovision"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/ipam"
	"github.com/AlanD20/groundplane/internal/common/serviceobservation"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/moby/moby/api/types/container"
	"github.com/moby/moby/api/types/network"
	"github.com/moby/moby/client"
)

// ProvisionedPostgresRuntime pins the exact objects already created under
// native placement. A readback must never use names to adopt another object.
type ProvisionedPostgresRuntime struct {
	OwnerHeadRevision int64
	PrimaryContainer  string
	ProxyContainer    string
	ConsumerNetwork   string
	UpstreamNetwork   string
	PrimaryStorage    backingchange.PostgresStorageIdentity
}

// ReadProvisionedPostgresTopology samples physical identities for the first
// installation. The caller must first open the sealed plan, bracket live
// Envoy and persisted config with this same read, and separately prove the
// primary mount, Compose config and data inode.
func (executor *Executor) ReadProvisionedPostgresTopology(
	ctx context.Context,
	plan backingprovision.ManagedPostgresProvision,
	runtime ProvisionedPostgresRuntime,
	attemptStartedAt time.Time,
) (backingchange.ManagedPostgresTopology, error) {
	var zero backingchange.ManagedPostgresTopology
	if ctx == nil || runtime.OwnerHeadRevision <= 0 || !runtime.PrimaryStorage.Valid() || attemptStartedAt.IsZero() ||
		!dockerID(
			runtime.PrimaryContainer,
		) || !dockerID(runtime.ProxyContainer) || runtime.PrimaryContainer == runtime.ProxyContainer ||
		!dockerID(
			runtime.ConsumerNetwork,
		) || !dockerID(runtime.UpstreamNetwork) || runtime.ConsumerNetwork == runtime.UpstreamNetwork {
		return zero, invalidFreshPostgresTopology()
	}
	artifact, err := executionplan.OpenNativePredecessorArtifact(plan.EnvironmentID, plan.Compose)
	if err != nil || len(artifact.GetVolumes()) != 1 || artifact.Volumes[0].GetVolumeId() != plan.DataVolumeID {
		return zero, invalidFreshPostgresTopology()
	}
	ctx, cancel := context.WithTimeout(ctx, observationLimit)
	defer cancel()
	selected := Selection{ProjectID: plan.ProjectID, EnvironmentID: plan.EnvironmentID,
		ConsumerNetwork: Network{ID: plan.ConsumerID, DockerID: runtime.ConsumerNetwork},
		UpstreamNetwork: Network{ID: plan.UpstreamID, DockerID: runtime.UpstreamNetwork}}
	primary := Runtime{ContainerID: runtime.PrimaryContainer, ImageID: plan.PrimaryImageID, ServiceID: plan.PrimaryID,
		ComposeName: "gp-db-instance-" + strings.ToLower(
			plan.PrimaryID,
		), AppliedPlanID: plan.PlanID, RenderGeneration: 1}
	proxy := Runtime{ContainerID: runtime.ProxyContainer, ImageID: plan.ProxyImageID, ServiceID: plan.ProxyID,
		ComposeName: "gp-db-proxy-" + strings.ToLower(plan.ProxyID), AppliedPlanID: plan.PlanID, RenderGeneration: 1}
	primaryRead, err := executor.readFreshPostgresProcess(ctx, selected, &primary, attemptStartedAt, true)
	if err != nil {
		return zero, err
	}
	proxyRead, err := executor.readFreshPostgresProcess(ctx, selected, &proxy, attemptStartedAt, false)
	if err != nil {
		return zero, err
	}
	consumer, err := executor.inspectNetwork(ctx, selected, selected.ConsumerNetwork, plan.ConsumerInternal)
	if err != nil {
		return zero, err
	}
	upstream, err := executor.inspectNetwork(ctx, selected, selected.UpstreamNetwork, true)
	if err != nil {
		return zero, err
	}
	consumerPeer := proxyRead.NetworkSettings.Networks[consumer.Name]
	proxyUpstream := proxyRead.NetworkSettings.Networks[upstream.Name]
	primaryUpstream := primaryRead.NetworkSettings.Networks[upstream.Name]
	if !matchesFreshPostgresBridge(consumer, plan.ConsumerSubnet, plan.ConsumerInternal) ||
		!matchesFreshPostgresBridge(upstream, plan.UpstreamSubnet, true) ||
		len(primaryRead.NetworkSettings.Networks) != 1 || len(proxyRead.NetworkSettings.Networks) != 2 ||
		len(consumer.Containers) != 1 || len(upstream.Containers) != 2 ||
		!matchesFreshPostgresPeer(consumer, proxy.ContainerID, consumerPeer, plan.ConsumerSubnet) ||
		!slices.Contains(consumerPeer.Aliases, backingendpoint.New(plan.ServiceID)) ||
		!matchesFreshPostgresPeer(upstream, proxy.ContainerID, proxyUpstream, plan.UpstreamSubnet) ||
		!matchesFreshPostgresPeer(upstream, primary.ContainerID, primaryUpstream, plan.UpstreamSubnet) {
		return zero, invalidFreshPostgresTopology()
	}
	if err := executor.requireFreshPostgresPair(ctx, selected, consumer, upstream, runtime); err != nil {
		return zero, err
	}
	manifest, err := backingendpoint.RenderManagedProxy(plan.Route.ReleaseID, plan.Route.Generation,
		backingchange.ManagedPostgresPort, plan.Route.Upstream)
	if err != nil {
		return zero, err
	}
	configDigest, artifactDigest := sha256.Sum256(manifest), sha256.Sum256(plan.Compose)
	topology := backingchange.ManagedPostgresTopology{
		ServiceID: plan.ServiceID, OwnerHeadRevision: runtime.OwnerHeadRevision, RenderGeneration: 1, HostID: plan.Placement.HostID,
		Proxy: backingchange.ManagedEndpointProxy(proxy),
		Primary: backingchange.FenceTarget{
			Engine: backingchange.Postgres, ContainerID: primary.ContainerID, ImageID: primary.ImageID, StartedAt: primary.StartedAt,
			ProjectID: plan.ProjectID, EnvironmentID: plan.EnvironmentID, ServiceID: primary.ServiceID, ComposeName: primary.ComposeName,
			AppliedPlanID: primary.AppliedPlanID, RenderGeneration: primary.RenderGeneration, DataVolumeID: plan.DataVolumeID,
			DataVolumeKey: artifact.Volumes[0].GetComposeName(), RestartPolicy: backingchange.RestartPolicy{Name: "unless-stopped"},
		},
		PrimaryStorage: runtime.PrimaryStorage, PrimaryArtifactID: artifact.ArtifactId, PrimaryArtifactSHA256: hex.EncodeToString(artifactDigest[:]),
		PrimaryEndpointID: primaryUpstream.EndpointID, ConsumerNetwork: backingchange.ManagedEndpointNetwork(selected.ConsumerNetwork),
		ConsumerEndpointID: consumerPeer.EndpointID, ConsumerIP: consumerPeer.IPAddress,
		UpstreamNetwork: backingchange.ManagedEndpointNetwork(
			selected.UpstreamNetwork,
		), UpstreamSubnet: plan.UpstreamSubnet,
		ProxyUpstreamEndpointID: proxyUpstream.EndpointID, ProxyUpstreamIP: proxyUpstream.IPAddress, SpareIP: plan.SpareIP,
		Route: plan.Route, Port: backingchange.ManagedPostgresPort, ConfigSHA256: hex.EncodeToString(configDigest[:]),
	}
	if primaryUpstream.IPAddress != plan.Route.Upstream || proxyUpstream.IPAddress != plan.ProxyIP ||
		topology.Validate() != nil || ctx.Err() != nil {
		return zero, invalidFreshPostgresTopology()
	}
	return topology, nil
}

func (executor *Executor) readFreshPostgresProcess(
	ctx context.Context,
	owner Selection,
	selected *Runtime,
	attemptStartedAt time.Time,
	primary bool,
) (container.InspectResponse, error) {
	result, err := executor.docker.ContainerInspect(ctx, selected.ContainerID, client.ContainerInspectOptions{})
	if err != nil {
		return container.InspectResponse{}, errs.Wrap(errs.KindStateConflict, err)
	}
	state := result.Container.State
	if state == nil {
		return container.InspectResponse{}, invalidFreshPostgresTopology()
	}
	started, err := time.Parse(time.RFC3339Nano, state.StartedAt)
	if err != nil || started.Before(attemptStartedAt) || started.After(time.Now()) {
		return container.InspectResponse{}, invalidFreshPostgresTopology()
	}
	selected.StartedAt = started.UTC()
	observed, err := executor.inspectRuntime(ctx, owner, *selected)
	if err != nil {
		return container.InspectResponse{}, err
	}
	created, err := time.Parse(time.RFC3339Nano, observed.Created)
	if err != nil || created.Before(attemptStartedAt) || created.After(started) || observed.RestartCount != 0 ||
		observed.HostConfig.RestartPolicy != (container.RestartPolicy{Name: container.RestartPolicyUnlessStopped}) ||
		observed.HostConfig.Privileged ||
		primary && (observed.State.Health == nil || observed.State.Health.Status != container.Healthy) {
		return container.InspectResponse{}, invalidFreshPostgresTopology()
	}
	return observed, nil
}

func matchesFreshPostgresBridge(bridge network.Inspect, subnet netip.Prefix, internal bool) bool {
	if bridge.Internal != internal || !bridge.EnableIPv4 || bridge.EnableIPv6 || bridge.Ingress || bridge.ConfigOnly ||
		len(bridge.Options) != 0 ||
		bridge.IPAM.Driver != "default" ||
		len(bridge.IPAM.Options) != 0 ||
		len(bridge.IPAM.Config) != 1 {
		return false
	}
	config := bridge.IPAM.Config[0]
	return config.Subnet == subnet && config.Gateway == subnet.Addr().Next() && !config.IPRange.IsValid() &&
		len(config.AuxAddress) == 0
}

func matchesFreshPostgresPeer(
	bridge network.Inspect,
	containerID string,
	endpoint *network.EndpointSettings,
	subnet netip.Prefix,
) bool {
	return matchesEndpoint(bridge, containerID, endpoint) &&
		validPrivateUpstreamMember(bridge.Containers[containerID], subnet) &&
		ipam.ValidateUsableIPv4(subnet, endpoint.IPAddress) == nil &&
		!endpoint.GlobalIPv6Address.IsValid() &&
		!foreignPrivateAddress(endpoint)
}

func (executor *Executor) requireFreshPostgresPair(
	ctx context.Context,
	owner Selection,
	consumer, upstream network.Inspect,
	runtime ProvisionedPostgresRuntime,
) error {
	listed, err := executor.docker.ContainerList(
		ctx,
		client.ContainerListOptions{All: true, Limit: serviceobservation.MaximumContainers + 1},
	)
	if err != nil || len(listed.Items) > serviceobservation.MaximumContainers {
		return invalidFreshPostgresTopology()
	}
	project := "gp-" + strings.ToLower(owner.EnvironmentID)
	seen := make(map[string]bool, len(listed.Items))
	for _, entry := range listed.Items {
		if !dockerID(entry.ID) || seen[entry.ID] {
			return invalidFreshPostgresTopology()
		}
		seen[entry.ID] = true
		known := entry.ID == runtime.PrimaryContainer || entry.ID == runtime.ProxyContainer
		if !known && (entry.Labels["com.docker.compose.project"] == project ||
			entry.Labels["com.groundplane.environment-id"] == owner.EnvironmentID ||
			entry.HostConfig.NetworkMode == consumer.Name || entry.HostConfig.NetworkMode == consumer.ID ||
			entry.HostConfig.NetworkMode == upstream.Name || entry.HostConfig.NetworkMode == upstream.ID) {
			return invalidFreshPostgresTopology()
		}
		if entry.NetworkSettings == nil {
			if known {
				return invalidFreshPostgresTopology()
			}
			continue
		}
		consumerAttached, upstreamAttached := false, false
		for name, endpoint := range entry.NetworkSettings.Networks {
			if name == consumer.Name || endpoint != nil && endpoint.NetworkID == consumer.ID {
				if entry.ID != runtime.ProxyContainer || name != consumer.Name ||
					!matchesEndpoint(consumer, entry.ID, endpoint) {
					return invalidFreshPostgresTopology()
				}
				consumerAttached = true
			}
			if name == upstream.Name || endpoint != nil && endpoint.NetworkID == upstream.ID {
				if !known || name != upstream.Name || !matchesEndpoint(upstream, entry.ID, endpoint) {
					return invalidFreshPostgresTopology()
				}
				upstreamAttached = true
			}
		}
		if upstreamAttached != known || consumerAttached != (entry.ID == runtime.ProxyContainer) {
			return invalidFreshPostgresTopology()
		}
	}
	if !seen[runtime.PrimaryContainer] || !seen[runtime.ProxyContainer] {
		return invalidFreshPostgresTopology()
	}
	return ctx.Err()
}

func invalidFreshPostgresTopology() error {
	return errs.New(
		errs.KindStateConflict,
		"Managed PostgreSQL requires its exact fresh primary, stable proxy and owned bridges",
	)
}
