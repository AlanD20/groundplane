package backingproxy

import (
	"context"
	"net/netip"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingendpoint"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/networkname"
	"github.com/AlanD20/groundplane/internal/common/workloadimage"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/moby/moby/api/types/container"
	"github.com/moby/moby/api/types/network"
	"github.com/moby/moby/client"
)

func prepare(
	selected Selection,
	transition backingendpoint.ManagedTransition,
) (backingendpoint.SealedManagedTransition, error) {
	if ids.Validate(ids.KindProject, selected.ProjectID) != nil ||
		ids.Validate(ids.KindEnvironment, selected.EnvironmentID) != nil ||
		!validRuntime(selected.Proxy) ||
		!validRuntime(selected.Destination) ||
		!validNetwork(selected.ConsumerNetwork) ||
		!dockerID(selected.ConsumerEndpointID) ||
		!selected.ConsumerIP.Is4() ||
		!selected.ConsumerIP.IsPrivate() ||
		!validNetwork(selected.UpstreamNetwork) ||
		selected.Proxy.ContainerID == selected.Destination.ContainerID ||
		selected.Proxy.ServiceID == selected.Destination.ServiceID ||
		selected.Proxy.ServiceID == transition.ServiceID ||
		selected.Destination.ServiceID == transition.ServiceID ||
		selected.ConsumerNetwork.DockerID == selected.UpstreamNetwork.DockerID ||
		selected.ConsumerNetwork.ID == selected.UpstreamNetwork.ID {
		return backingendpoint.SealedManagedTransition{}, errs.New(
			errs.KindValidationFailed,
			"managed database endpoint runtime or network selection is invalid",
		)
	}
	return transition.Seal()
}

func validRuntime(runtime Runtime) bool {
	return dockerID(runtime.ContainerID) && workloadimage.LocalIDValid(runtime.ImageID) &&
		!runtime.StartedAt.IsZero() &&
		ids.Validate(ids.KindService, runtime.ServiceID) == nil &&
		ids.Validate(ids.KindPlan, runtime.AppliedPlanID) == nil &&
		runtime.RenderGeneration > 0 &&
		runtime.ComposeName != "" &&
		len(runtime.ComposeName) <= 255 &&
		strings.IndexFunc(runtime.ComposeName, func(r rune) bool {
			return !(r >= '0' && r <= '9' || r >= 'a' && r <= 'z' || r >= 'A' && r <= 'Z' || r == '-' || r == '_' || r == '.')
		}) == -1
}

func validNetwork(value Network) bool {
	return ids.Validate(ids.KindNetwork, value.ID) == nil && dockerID(value.DockerID)
}

func dockerID(value string) bool {
	return len(value) == 64 && workloadimage.LocalIDValid("sha256:"+value)
}

func (executor *Executor) attestProxy(ctx context.Context, selected Selection, serviceID string) error {
	proxy, err := executor.inspectRuntime(ctx, selected, selected.Proxy)
	if err != nil {
		return err
	}
	if len(proxy.NetworkSettings.Networks) != 2 {
		return errs.New(errs.KindStateConflict, "managed database proxy network membership changed")
	}
	consumer, err := executor.inspectNetwork(ctx, selected, selected.ConsumerNetwork, false)
	if err != nil {
		return err
	}
	upstream, err := executor.inspectNetwork(ctx, selected, selected.UpstreamNetwork, true)
	if err != nil {
		return err
	}
	consumerEndpoint := proxy.NetworkSettings.Networks[consumer.Name]
	upstreamEndpoint := proxy.NetworkSettings.Networks[upstream.Name]
	alias := backingendpoint.New(serviceID)
	if !matchesEndpoint(consumer, proxy.ID, consumerEndpoint) ||
		!matchesEndpoint(upstream, proxy.ID, upstreamEndpoint) ||
		consumerEndpoint.EndpointID != selected.ConsumerEndpointID ||
		consumerEndpoint.IPAddress != selected.ConsumerIP ||
		!slices.Contains(consumerEndpoint.Aliases, alias) {
		return errs.New(errs.KindStateConflict, "stable database alias or managed proxy attachment changed")
	}
	for containerID := range consumer.Containers {
		if containerID == proxy.ID {
			continue
		}
		if !dockerID(containerID) {
			return errs.New(errs.KindStateConflict, "database consumer network contains an invalid Docker identity")
		}
		result, err := executor.docker.ContainerInspect(ctx, containerID, client.ContainerInspectOptions{})
		member := result.Container
		if err != nil || member.ID != containerID || member.NetworkSettings == nil {
			return errs.New(errs.KindStateConflict, "database consumer network changed during alias inspection")
		}
		endpoint := member.NetworkSettings.Networks[consumer.Name]
		if !matchesEndpoint(consumer, containerID, endpoint) {
			return errs.New(errs.KindStateConflict, "database consumer network endpoint changed during inspection")
		}
		shadowsAlias := func(value string) bool { return strings.EqualFold(strings.TrimSuffix(value, "."), alias) }
		if shadowsAlias(strings.TrimPrefix(member.Name, "/")) ||
			slices.ContainsFunc(
				endpoint.Aliases,
				shadowsAlias,
			) || slices.ContainsFunc(endpoint.DNSNames, shadowsAlias) {
			return errs.New(errs.KindStateConflict, "another container owns the stable database endpoint alias")
		}
	}
	return ctx.Err()
}

func (executor *Executor) attestDestination(ctx context.Context, selected Selection, address netip.Addr) error {
	database, err := executor.inspectRuntime(ctx, selected, selected.Destination)
	if err != nil {
		return err
	}
	upstream, err := executor.inspectNetwork(ctx, selected, selected.UpstreamNetwork, true)
	if err != nil {
		return err
	}
	endpoint := database.NetworkSettings.Networks[upstream.Name]
	if len(database.NetworkSettings.Networks) != 1 || !matchesEndpoint(upstream, database.ID, endpoint) ||
		endpoint.IPAddress != address || endpoint.EndpointID != selected.DestinationEndpointID {
		return errs.New(
			errs.KindStateConflict,
			"database destination no longer owns its sealed private upstream address",
		)
	}
	return ctx.Err()
}

func matchesEndpoint(selected network.Inspect, containerID string, endpoint *network.EndpointSettings) bool {
	member, present := selected.Containers[containerID]
	return present && endpoint != nil && endpoint.NetworkID == selected.ID && dockerID(endpoint.EndpointID) &&
		endpoint.EndpointID == member.EndpointID && endpoint.IPAddress.Is4() && endpoint.IPAddress.IsPrivate() &&
		member.IPv4Address.Addr() == endpoint.IPAddress
}

func (executor *Executor) inspectNetwork(
	ctx context.Context,
	owner Selection,
	selected Network,
	private bool,
) (network.Inspect, error) {
	result, err := executor.docker.NetworkInspect(ctx, selected.DockerID, client.NetworkInspectOptions{})
	if err != nil {
		return network.Inspect{}, errs.Wrap(errs.KindStateConflict, err)
	}
	name, err := networkname.New(selected.ID)
	if err != nil {
		return network.Inspect{}, err
	}
	observed := result.Network
	if observed.ID != selected.DockerID || observed.Name != name || observed.Driver != "bridge" ||
		observed.Scope != "local" ||
		private && !observed.Internal ||
		!sameOwner(observed.Labels, owner, "network") {
		return network.Inspect{}, errs.New(
			errs.KindStateConflict,
			"managed database network no longer matches its sealed identity",
		)
	}
	return observed, ctx.Err()
}

func (executor *Executor) inspectRuntime(
	ctx context.Context,
	owner Selection,
	runtime Runtime,
) (container.InspectResponse, error) {
	result, err := executor.docker.ContainerInspect(ctx, runtime.ContainerID, client.ContainerInspectOptions{})
	if err != nil {
		return container.InspectResponse{}, errs.Wrap(errs.KindStateConflict, err)
	}
	observed := result.Container
	if observed.ID != runtime.ContainerID || observed.Image != runtime.ImageID || observed.Config == nil ||
		observed.State == nil ||
		observed.HostConfig == nil ||
		observed.NetworkSettings == nil ||
		observed.HostConfig.PublishAllPorts ||
		observed.State.Status != container.StateRunning ||
		!observed.State.Running ||
		observed.State.Pid <= 0 ||
		observed.State.Paused ||
		observed.State.Restarting ||
		observed.State.Dead {
		return container.InspectResponse{}, errs.New(
			errs.KindStateConflict,
			"managed database endpoint container changed or is no longer running",
		)
	}
	for _, bindings := range observed.HostConfig.PortBindings {
		if len(bindings) != 0 {
			return container.InspectResponse{}, errs.New(
				errs.KindStateConflict,
				"managed database endpoint has an unexpected published port",
			)
		}
	}
	if !matchesRuntimeOwnership(observed, owner, runtime) {
		return container.InspectResponse{}, errs.New(
			errs.KindStateConflict,
			"managed database endpoint runtime ownership or start changed",
		)
	}
	return observed, ctx.Err()
}

func matchesRuntimeOwnership(observed container.InspectResponse, owner Selection, runtime Runtime) bool {
	started, err := time.Parse(time.RFC3339Nano, observed.State.StartedAt)
	labels := observed.Config.Labels
	return err == nil && started.Equal(runtime.StartedAt) && sameOwner(labels, owner, "service") &&
		labels["com.groundplane.service-id"] == runtime.ServiceID && labels["com.groundplane.plan-id"] == runtime.AppliedPlanID &&
		labels["com.groundplane.render-generation"] == strconv.FormatUint(runtime.RenderGeneration, 10) &&
		labels["com.docker.compose.project"] == "gp-"+strings.ToLower(owner.EnvironmentID) &&
		labels["com.docker.compose.service"] == runtime.ComposeName && labels["com.groundplane.component-id"] == ""
}

func sameOwner(labels map[string]string, owner Selection, kind string) bool {
	return labels["com.groundplane.managed"] == "true" && labels["com.groundplane.kind"] == kind &&
		labels["com.groundplane.project-id"] == owner.ProjectID && labels["com.groundplane.environment-id"] == owner.EnvironmentID &&
		labels["com.groundplane.tenant-id"] == ""
}
