package backingproxy

import (
	"errors"
	"net/netip"
	"strings"
	"testing"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/moby/moby/api/types/container"
	"github.com/moby/moby/api/types/network"
)

func TestManagedPostgresCandidateAddressRequiresVacantOwnedBridgeAndOriginalRoute(t *testing.T) {
	for _, trial := range []struct {
		name   string
		change func(*fakeDaemon)
	}{
		{name: "both exact members and original route"},
		{name: "proxy lacks locked activation tools", change: func(daemon *fakeDaemon) {
			daemon.managedToolsError = errors.New("flock unavailable")
		}},
		{name: "prior runtime already detached", change: func(daemon *fakeDaemon) {
			bridge := daemon.networks[daemon.selection.UpstreamNetwork.DockerID]
			delete(bridge.Containers, daemon.selection.Destination.ContainerID)
		}},
		{name: "route already switched", change: func(daemon *fakeDaemon) { daemon.current = daemon.after }},
		{name: "serving network attachment replaced during observation", change: func(daemon *fakeDaemon) {
			daemon.afterObservation = func(daemon *fakeDaemon) {
				bridge := daemon.networks[daemon.selection.UpstreamNetwork.DockerID]
				member := bridge.Containers[daemon.selection.Destination.ContainerID]
				member.EndpointID = strings.Repeat("4", 64)
				bridge.Containers[daemon.selection.Destination.ContainerID] = member
				daemon.containers[daemon.selection.Destination.ContainerID].NetworkSettings.Networks[bridge.Name].EndpointID = member.EndpointID
			}
		}},
		{name: "another runtime references private bridge while stopped", change: func(daemon *fakeDaemon) {
			id := strings.Repeat("7", 64)
			daemon.containers[id] = container.InspectResponse{ID: id, HostConfig: &container.HostConfig{
				NetworkMode: container.NetworkMode(daemon.selection.UpstreamNetwork.DockerID),
			}}
		}},
		{name: "candidate address claimed by unlisted attachment", change: func(daemon *fakeDaemon) {
			id := strings.Repeat("7", 64)
			bridge := daemon.networks[daemon.selection.UpstreamNetwork.DockerID]
			daemon.containers[id] = container.InspectResponse{ID: id, NetworkSettings: &container.NetworkSettings{
				Networks: map[string]*network.EndpointSettings{bridge.Name: {NetworkID: bridge.ID,
					IPAMConfig: &network.EndpointIPAMConfig{IPv4Address: daemon.transition.After.Upstream}}},
			}}
		}},
		{name: "IPAM reserved the candidate address", change: func(daemon *fakeDaemon) {
			bridge := daemon.networks[daemon.selection.UpstreamNetwork.DockerID]
			bridge.IPAM.Config[0].AuxAddress = map[string]netip.Addr{"other": daemon.transition.After.Upstream}
		}},
		{name: "stable consumer alias collision", change: (*fakeDaemon).addDuplicateAlias},
		{name: "private bridge owner changed", change: func(daemon *fakeDaemon) {
			bridge := daemon.networks[daemon.selection.UpstreamNetwork.DockerID]
			bridge.Labels["com.groundplane.environment-id"] = ids.New(ids.KindEnvironment)
		}},
	} {
		t.Run(trial.name, func(t *testing.T) {
			executor, daemon, plan, reviewed := managedCandidateAddressFixture(t)
			if trial.change != nil {
				trial.change(daemon)
			}
			observed, err := executor.InspectCandidateAddress(t.Context(), plan, reviewed)
			if (trial.change != nil) != (err != nil) || daemon.activations != 0 || daemon.admissions != 0 {
				t.Fatalf("unexpected address gate result: %+v, %v, activations=%d", observed, err, daemon.activations)
			}
			if err == nil && (observed.ProxyContainerID != reviewed.Proxy.ContainerID ||
				observed.UpstreamDockerID != reviewed.UpstreamNetwork.DockerID || observed.CandidateIP != reviewed.Transition.After.Upstream ||
				observed.ServingEpoch != plan.EndpointEpoch || observed.ConfigSHA256 == "" || observed.ObservedAt.IsZero()) {
				t.Fatalf("candidate address proof lost the exact proxy or membership %+v", observed)
			}
		})
	}
}

func managedCandidateAddressFixture(
	t *testing.T,
) (*Executor, *fakeDaemon, backingchange.Plan, backingchange.ManagedEndpointAuthority) {
	t.Helper()
	executor, daemon, selected, transition := fixture(t)
	transition.Port = 5432
	daemon.transition = transition
	daemon.before = envoyFrame(t, transition.Port, transition.Before)
	daemon.after = envoyFrame(t, transition.Port, transition.After)
	daemon.current = daemon.before
	bridge := daemon.networks[selected.UpstreamNetwork.DockerID]
	bridge.EnableIPv4 = true
	bridge.IPAM = network.IPAM{Driver: "default", Config: []network.IPAMConfig{{
		Subnet: netip.MustParsePrefix("10.92.2.0/24"), Gateway: netip.MustParseAddr("10.92.2.1"),
	}}}
	serving := bridge.Containers[selected.Destination.ContainerID]
	serving.IPv4Address = netip.PrefixFrom(transition.Before.Upstream, 24)
	bridge.Containers[selected.Destination.ContainerID] = serving
	daemon.networks[bridge.ID] = bridge
	daemon.containers[selected.Destination.ContainerID].NetworkSettings.Networks[bridge.Name].IPAddress = transition.Before.Upstream
	input := func(seed string) workexecution.Input {
		return workexecution.Input{ID: ids.New(ids.KindPlan), SHA256: strings.Repeat(seed, 64)}
	}
	previous, archive := input("3"), input("5")
	plan := backingchange.Plan{
		ID:             ids.New(ids.KindPlan),
		BackingProject: selected.ProjectID,
		Environment:    selected.EnvironmentID,
		Service:        transition.ServiceID,
		Operation:      backingchange.RestoreInstance,
		Mode:           backingchange.Managed,
		RecoveryPoint: ids.New(
			ids.KindRecoveryPoint,
		),
		RestoreArtifact: &archive,
		PriorRuntime:    &previous,
		PriorVolume:     ids.New(ids.KindVolume),
		CandidateInput: input(
			"6",
		),
		CandidateVolume: ids.New(ids.KindVolume),
		Consumers:       input("7"),
		EndpointEpoch:   transition.Before.Generation,
	}
	reference, err := plan.Reference()
	if err != nil {
		t.Fatal(err)
	}
	reviewed := backingchange.ManagedEndpointAuthority{Plan: reference, HostID: ids.New(ids.KindHost),
		OriginalVolumeKey: "retained-data",
		Original:          backingchange.RuntimeGeneration{Runtime: previous, VolumeID: plan.PriorVolume},
		CandidateInput:    plan.CandidateInput, CandidateVolumeID: plan.CandidateVolume, CandidateServiceID: ids.New(ids.KindService),
		CandidateComposeName: "candidate", CandidateRenderGeneration: 3, Proxy: backingchange.ManagedEndpointProxy(selected.Proxy),
		ConsumerNetwork: backingchange.ManagedEndpointNetwork(
			selected.ConsumerNetwork,
		), ConsumerEndpointID: selected.ConsumerEndpointID,
		ConsumerIP: selected.ConsumerIP, UpstreamNetwork: backingchange.ManagedEndpointNetwork(selected.UpstreamNetwork), Transition: transition}
	return executor, daemon, plan, reviewed
}
