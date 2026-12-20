package composehelper

import (
	"context"
	"encoding/json"
	"net/netip"
	"time"

	"github.com/AlanD20/groundplane/internal/common/ipam"
	"github.com/AlanD20/groundplane/internal/common/runner"
	"github.com/AlanD20/groundplane/pkg/errs"
)

type managedProvisionRuntime struct {
	primary  managedProvisionContainer
	proxy    managedProvisionContainer
	networks map[string]string
}

func inspectManagedProvisionRuntime(ctx context.Context, commands runner.Runner, spec managedPostgresDormantSpec,
	prepared ManagedPostgresDormantPreparation, startedAt time.Time,
) (managedProvisionRuntime, error) {
	var zero managedProvisionRuntime
	if err := inspectManagedPostgresDormantProject(ctx, commands, spec); err != nil {
		return zero, err
	}
	primary, err := inspectManagedProvisionContainer(
		ctx,
		commands,
		spec,
		spec.primary,
		prepared.PrimaryConfigHash,
		startedAt,
	)
	if err != nil || primary.ID != prepared.PrimaryContainer {
		return zero, errs.WrapJoined(errs.KindStateConflict, invalidManagedPostgresDormant(), err)
	}
	proxy, err := inspectManagedProvisionContainer(ctx, commands, spec, spec.proxy, prepared.ProxyConfigHash, startedAt)
	if err != nil || proxy.ID != prepared.ProxyContainer {
		return zero, errs.WrapJoined(errs.KindStateConflict, invalidManagedPostgresDormant(), err)
	}
	if err := verifyManagedProvisionStorage(spec, prepared.PrimaryStorage, neverStartedPostgres(primary.State)); err != nil {
		return zero, err
	}
	if id, err := inspectDormantManagedDataVolume(ctx, commands, spec); err != nil || id != spec.data.DockerName {
		return zero, errs.WrapJoined(errs.KindStateConflict, invalidManagedPostgresDormant(), err)
	}
	if present, err := inspectPostgresSocketVolume(ctx, commands, *spec.socket); err != nil || !present {
		return zero, errs.WrapJoined(errs.KindStateConflict, invalidManagedPostgresDormant(), err)
	}
	if err := verifyManagedProvisionBridge(ctx, commands, spec.consumer, prepared.ConsumerNetwork, startedAt, spec.plan.ConsumerSubnet,
		managedProvisionPeer{container: proxy}); err != nil {
		return zero, err
	}
	if err := verifyManagedProvisionBridge(ctx, commands, spec.upstream, prepared.UpstreamNetwork, startedAt, spec.plan.UpstreamSubnet,
		managedProvisionPeer{container: primary, address: spec.plan.Route.Upstream}, managedProvisionPeer{container: proxy, address: spec.plan.ProxyIP}); err != nil {
		return zero, err
	}
	return managedProvisionRuntime{primary: primary, proxy: proxy,
		networks: map[string]string{
			spec.consumer.Name: prepared.ConsumerNetwork,
			spec.upstream.Name: prepared.UpstreamNetwork,
		}}, ctx.Err()
}

func (runtime managedProvisionRuntime) matchesStartBoundary(
	spec managedPostgresDormantSpec,
	grant ManagedPostgresProvisionStartGrant,
	primaryReceipt *ManagedPostgresProvisionStarted,
) bool {
	primary, proxy := runtime.primary, runtime.proxy
	if grant.Action == ManagedPostgresStartPrimary {
		if !neverStartedPostgres(proxy.State) || !spec.hasInactiveProvisionAttachments(proxy, false, runtime.networks) {
			return false
		}
		if !grant.ReplayOnly {
			return neverStartedPostgres(primary.State) &&
				spec.hasInactiveProvisionAttachments(primary, true, runtime.networks)
		}
		return runningManagedProvisionProcess(primary, grant.AdmittedAt, spec.upstream.Name)
	}
	if primaryReceipt == nil ||
		!runningManagedProvisionProcess(primary, primaryReceipt.StartedAt, spec.upstream.Name) ||
		!primary.State.StartedAt.Equal(primaryReceipt.StartedAt) ||
		!managedProvisionPrimaryHealthy(primary.State) {
		return false
	}
	if !grant.ReplayOnly {
		return neverStartedPostgres(proxy.State) && spec.hasInactiveProvisionAttachments(proxy, false, runtime.networks)
	}
	return runningManagedProvisionProcess(proxy, grant.AdmittedAt, spec.upstream.Name, spec.consumer.Name)
}

func runningManagedProvisionProcess(
	container managedProvisionContainer,
	admittedAt time.Time,
	networks ...string,
) bool {
	state := container.State
	if state == nil || state.Status != "running" || !state.Running || state.Paused || state.Restarting || state.Dead ||
		state.OOMKilled ||
		state.ExitCode != 0 ||
		state.PID <= 0 ||
		state.StartedAt.IsZero() ||
		state.StartedAt.Before(admittedAt) ||
		state.StartedAt.After(time.Now()) ||
		!state.FinishedAt.IsZero() ||
		container.SandboxID == "" ||
		len(container.Networks) != len(networks) {
		return false
	}
	for _, network := range networks {
		if container.Networks[network] == nil {
			return false
		}
	}
	for _, bindings := range container.Ports {
		if len(bindings) != 0 {
			return false
		}
	}
	return true
}

type managedProvisionPeer struct {
	container managedProvisionContainer
	address   netip.Addr
}

func verifyManagedProvisionBridge(ctx context.Context, commands runner.Runner, expected ensuredNetwork, id string,
	startedAt time.Time, subnet netip.Prefix, peers ...managedProvisionPeer,
) error {
	result, err := runEntryCommand(ctx, commands, runner.RunCmdOpts{Name: DockerExecutable,
		Args: []string{"network", "inspect", "--format", "{{json .}}", id}})
	if err != nil {
		return err
	}
	defer clear(result.Stdout)
	var observed struct {
		inspectedOwnedNetwork
		Created    time.Time
		Scope      string
		Ingress    bool
		ConfigOnly bool
		Containers map[string]struct {
			EndpointID  string
			IPv4Address netip.Prefix
			IPv6Address string
		}
	}
	if json.Unmarshal(result.Stdout, &observed) != nil || observed.ID != id ||
		!ownedNetworkMatches(observed.inspectedOwnedNetwork, expected) ||
		observed.Created.Before(startedAt) ||
		observed.Created.After(time.Now()) ||
		observed.Scope != "local" ||
		observed.Ingress ||
		observed.ConfigOnly {
		return invalidManagedPostgresDormant()
	}
	attached := 0
	for _, peer := range peers {
		endpoint := peer.container.Networks[expected.Name]
		actual, found := observed.Containers[peer.container.ID]
		if neverStartedPostgres(peer.container.State) {
			if found ||
				endpoint != nil &&
					!endpoint.isInactive(dormantPostgresAttachment{address: peer.address, dockerID: id}) {
				return invalidManagedPostgresDormant()
			}
			continue
		}
		if !found || endpoint == nil || endpoint.NetworkID != id || !validOwnedNetworkID(endpoint.EndpointID) ||
			actual.EndpointID != endpoint.EndpointID || !actual.IPv4Address.IsValid() || actual.IPv4Address.Bits() != subnet.Bits() ||
			actual.IPv4Address.Addr().
				String() !=
				endpoint.IPAddress || actual.IPv6Address != "" || endpoint.GlobalIPv6Address != "" ||
			ipam.ValidateUsableIPv4(
				subnet,
				actual.IPv4Address.Addr(),
			) != nil || actual.IPv4Address.Addr() == subnet.Addr().Next() ||
			peer.address.IsValid() && actual.IPv4Address.Addr() != peer.address {
			return invalidManagedPostgresDormant()
		}
		attached++
	}
	if len(observed.Containers) != attached {
		return invalidManagedPostgresDormant()
	}
	return nil
}
