package backingfence

import (
	"context"
	"errors"
	"net/netip"
	"slices"
	"strings"
	"testing"

	"github.com/AlanD20/groundplane/internal/common/backingendpoint"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/networkname"
	"github.com/AlanD20/groundplane/internal/infra/docker/backingproxy"
	"github.com/containerd/errdefs"
	"github.com/moby/moby/api/types/container"
	"github.com/moby/moby/api/types/mount"
	"github.com/moby/moby/api/types/network"
	"github.com/moby/moby/api/types/volume"
	"github.com/moby/moby/client"
)

// QA BAK-22/24. Exact-ID 404 must be supplemented by ownership, network,
// alias and storage census. Ordinary connected consumers can remain attached.
func TestProveAbsenceVerifiesConsumerNetworkAndRetainedStorage(t *testing.T) {
	executor, daemon, target, _ := missingFixture(t)
	consumer := daemon.joinConsumer("1", "2", "10.93.1.3", "app")
	result, err := executor.ProveAbsence(t.Context(), target)
	if err != nil || result.PriorContainerID != target.PriorContainerID ||
		result.ConsumerDockerID != target.ConsumerNetwork.DockerID ||
		!slices.Equal(result.CheckedConsumerIDs, []string{consumer}) ||
		!slices.Equal(result.ObservedVolumeIDs, []string{target.RetainedVolumes[0].ID}) {
		t.Fatalf("absence census lost a reviewed resource: %+v, %v", result, err)
	}
}

// QA BAK-22/24. A new generation, accidental alias reuse or competing bind
// mount must fail even while the old immutable Docker ID returns 404.
func TestProveAbsenceRejectsAmbiguousResources(t *testing.T) {
	for _, test := range []struct {
		name   string
		modify func(*censusDocker, AbsenceTarget)
	}{
		{"new owned generation", func(daemon *censusDocker, target AbsenceTarget) {
			id := daemon.joinConsumer("1", "2", "10.93.1.3", "replacement")
			daemon.containers[id].Config.Labels = map[string]string{"com.groundplane.environment-id": target.EnvironmentID}
		}},
		{"foreign alias", func(daemon *censusDocker, target AbsenceTarget) {
			daemon.joinConsumer("1", "2", "10.93.1.3", strings.ToUpper(backingendpoint.New(target.ServiceID))+".")
		}},
		{"foreign named volume reference", func(daemon *censusDocker, _ AbsenceTarget) {
			id := daemon.joinConsumer("1", "2", "10.93.1.3", "app")
			entry := daemon.containers[id]
			entry.Mounts = append(entry.Mounts, container.MountPoint{Type: mount.TypeVolume, Name: daemon.volumes[0].Name})
			daemon.containers[id] = entry
		}},
		{"unowned local bind into old data", func(daemon *censusDocker, _ AbsenceTarget) {
			daemon.volumes = append(daemon.volumes, volume.Volume{Name: "foreign", Options: daemon.volumes[0].Options})
		}},
		{"consumer network torn read", func(daemon *censusDocker, _ AbsenceTarget) {
			id := daemon.joinConsumer("1", "2", "10.93.1.3", "app")
			delete(daemon.containers, id)
		}},
		{"consumer network replaced under same name", func(daemon *censusDocker, _ AbsenceTarget) { daemon.consumer.ID = strings.Repeat("f", 64) }},
		{"unreadable Docker list", func(daemon *censusDocker, _ AbsenceTarget) { daemon.listErr = errors.New("daemon inaccessible") }},
	} {
		t.Run(test.name, func(t *testing.T) {
			executor, daemon, target, _ := missingFixture(t)
			test.modify(daemon, target)
			if result, err := executor.ProveAbsence(t.Context(), target); err == nil || result.ServiceID != "" {
				t.Fatalf("ambiguous runtime yielded positive absence: %+v, %v", result, err)
			}
		})
	}
}

// QA BAK-22/24. A prepared candidate is permitted only as an exact isolated
// runtime. A stable proxy can hold the alias only while both live and restart
// readback point to the unoccupied predecessor IP.
func TestProveManagedAbsenceRequiresInactiveProxyAndPrivateCandidate(t *testing.T) {
	executor, daemon, target, candidate := missingFixture(t)
	candidate.RestartPolicy = RestartPolicy{Name: string(container.RestartPolicyDisabled)}
	entry := daemon.container
	entry.HostConfig.RestartPolicy = dockerRestartPolicy(candidate.RestartPolicy)
	entry.NetworkSettings = &container.NetworkSettings{Networks: make(map[string]*network.EndpointSettings)}
	attachToNetwork(&daemon.private, &entry, strings.Repeat("5", 64), "10.93.2.4")
	daemon.containers[candidate.ContainerID] = entry
	target.RetainedVolumes, target.Candidate = nil, &candidate
	result, err := executor.ProveAbsence(t.Context(), target)
	if err != nil || result.IsolatedCandidateID != candidate.ContainerID {
		t.Fatalf("isolated candidate prevented absence: %+v, %v", result, err)
	}
	proxyID := daemon.joinConsumer("3", "4", "10.93.1.4", backingendpoint.New(target.ServiceID))
	proxy := daemon.containers[proxyID]
	attachToNetwork(&daemon.private, &proxy, strings.Repeat("6", 64), "10.93.2.2")
	daemon.containers[proxyID] = proxy
	if _, err := executor.ProveAbsence(t.Context(), target); err == nil {
		t.Fatal("an unproved proxy alias was accepted")
	}
	selected := backingproxy.Selection{
		ProjectID: target.ProjectID, EnvironmentID: target.EnvironmentID, Proxy: backingproxy.Runtime{ContainerID: proxyID},
		Destination: backingproxy.Runtime{ContainerID: candidate.ContainerID, ImageID: candidate.ImageID,
			StartedAt: candidate.StartedAt, ServiceID: candidate.ServiceID, ComposeName: candidate.ComposeName,
			AppliedPlanID: candidate.AppliedPlanID, RenderGeneration: candidate.RenderGeneration},
		ConsumerNetwork: backingproxy.Network(
			target.ConsumerNetwork,
		), UpstreamNetwork: backingproxy.Network(target.PrivateNetwork),
	}
	transition := backingendpoint.ManagedTransition{ServiceID: target.ServiceID, Port: 3306,
		Before: backingendpoint.ManagedRoute{
			ReleaseID:  ids.New(ids.KindDeployment),
			Generation: 9,
			Upstream:   netip.MustParseAddr("10.93.2.3"),
		},
		After: backingendpoint.ManagedRoute{
			ReleaseID:  ids.New(ids.KindDeployment),
			Generation: 10,
			Upstream:   netip.MustParseAddr("10.93.2.4"),
		},
	}
	observer := &proxyObserver{expectedSelection: selected, expectedTransition: transition,
		observed: backingendpoint.ManagedObservation{ActiveGeneration: 9, RestartGeneration: 9, SavedGeneration: 9}}
	result, err = executor.ProveManagedAbsence(t.Context(), target, selected, transition, observer)
	if err != nil || result.InactiveProxyID != proxyID || result.InactiveProxyEpoch != 9 || observer.calls != 1 {
		t.Fatalf("inactive managed route could not be proved: %+v, %v", result, err)
	}
	observer.observed.ActiveGeneration = 10
	if _, err := executor.ProveManagedAbsence(t.Context(), target, selected, transition, observer); err == nil {
		t.Fatal("active route to the prepared candidate was accepted as absent")
	}
	observer.observed.ActiveGeneration = 9
	foreign := transition
	foreign.Before.Upstream = netip.MustParseAddr("10.93.1.3")
	if _, err := executor.ProveManagedAbsence(t.Context(), target, selected, foreign, observer); err == nil ||
		observer.calls != 2 {
		t.Fatal("foreign upstream was accepted as an unoccupied private address")
	}
	entry.HostConfig.PublishAllPorts = true
	if _, err := executor.ProveManagedAbsence(t.Context(), target, selected, transition, observer); err == nil {
		t.Fatal("published candidate bypassed the managed absence fence")
	}
}

type proxyObserver struct {
	expectedSelection  backingproxy.Selection
	expectedTransition backingendpoint.ManagedTransition
	observed           backingendpoint.ManagedObservation
	calls              int
}

func (observer *proxyObserver) Inspect(
	_ context.Context,
	selected backingproxy.Selection,
	transition backingendpoint.ManagedTransition,
) (backingendpoint.ManagedObservation, error) {
	if selected != observer.expectedSelection || transition != observer.expectedTransition {
		return backingendpoint.ManagedObservation{}, errors.New("unexpected managed readback")
	}
	observer.calls++
	return observer.observed, nil
}

type censusDocker struct {
	*fakeDocker
	consumer, private network.Inspect
	containers        map[string]container.InspectResponse
	volumes           []volume.Volume
	listErr           error
}

func (daemon *censusDocker) ContainerInspect(
	_ context.Context,
	id string,
	_ client.ContainerInspectOptions,
) (client.ContainerInspectResult, error) {
	observed, ok := daemon.containers[id]
	if !ok {
		return client.ContainerInspectResult{}, errdefs.ErrNotFound
	}
	return client.ContainerInspectResult{Container: observed}, nil
}

func (daemon *censusDocker) ContainerList(
	_ context.Context,
	options client.ContainerListOptions,
) (client.ContainerListResult, error) {
	if !options.All || options.Limit != 0 {
		return client.ContainerListResult{}, errors.New("absence census omitted Docker containers")
	}
	entries := make([]container.Summary, 0, len(daemon.containers))
	for id, entry := range daemon.containers {
		entries = append(entries, container.Summary{ID: id, Labels: entry.Config.Labels, Mounts: entry.Mounts,
			NetworkSettings: &container.NetworkSettingsSummary{Networks: entry.NetworkSettings.Networks}})
	}
	return client.ContainerListResult{Items: entries}, daemon.listErr
}

func (daemon *censusDocker) NetworkInspect(
	_ context.Context,
	id string,
	_ client.NetworkInspectOptions,
) (client.NetworkInspectResult, error) {
	for _, observed := range []network.Inspect{daemon.consumer, daemon.private} {
		if id == observed.ID || id == observed.Name {
			return client.NetworkInspectResult{Network: observed}, nil
		}
	}
	return client.NetworkInspectResult{}, errdefs.ErrNotFound
}

func (daemon *censusDocker) VolumeList(context.Context, client.VolumeListOptions) (client.VolumeListResult, error) {
	return client.VolumeListResult{Items: daemon.volumes}, nil
}

func (daemon *censusDocker) joinConsumer(idDigit, endpointDigit, address string, aliases ...string) string {
	id := strings.Repeat(idDigit, 64)
	entry := container.InspectResponse{
		ID:              id,
		Config:          &container.Config{},
		State:           &container.State{Status: container.StateRunning},
		NetworkSettings: &container.NetworkSettings{Networks: map[string]*network.EndpointSettings{}},
	}
	attachToNetwork(&daemon.consumer, &entry, strings.Repeat(endpointDigit, 64), address, aliases...)
	daemon.containers[id] = entry
	return id
}

func attachToNetwork(
	owner *network.Inspect,
	entry *container.InspectResponse,
	endpointID, address string,
	aliases ...string,
) {
	ip := netip.MustParseAddr(address)
	entry.NetworkSettings.Networks[owner.Name] = &network.EndpointSettings{
		NetworkID:  owner.ID,
		EndpointID: endpointID,
		IPAddress:  ip,
		DNSNames:   aliases,
	}
	owner.Containers[entry.ID] = network.EndpointResource{EndpointID: endpointID, IPv4Address: netip.PrefixFrom(ip, 24)}
}

func missingFixture(t *testing.T) (*Executor, *censusDocker, AbsenceTarget, Target) {
	t.Helper()
	base, engine, candidate := fixture(t, MySQL)
	consumerNetwork := AbsenceNetwork{
		ID:       ids.NewAt(ids.KindNetwork, candidate.StartedAt, 6),
		DockerID: strings.Repeat("c", 64),
	}
	privateNetwork := AbsenceNetwork{
		ID:       ids.NewAt(ids.KindNetwork, candidate.StartedAt, 7),
		DockerID: strings.Repeat("d", 64),
	}
	makeNetwork := func(value AbsenceNetwork, internal bool) network.Inspect {
		name, err := networkname.New(value.ID)
		if err != nil {
			t.Fatal(err)
		}
		return network.Inspect{
			Network: network.Network{
				ID:       value.DockerID,
				Name:     name,
				Scope:    "local",
				Driver:   "bridge",
				Internal: internal,
				Labels: map[string]string{"com.groundplane.managed": "true", "com.groundplane.kind": "network",
					"com.groundplane.project-id": candidate.ProjectID, "com.groundplane.environment-id": candidate.EnvironmentID,
					"com.docker.compose.project": "gp-" + strings.ToLower(candidate.EnvironmentID)},
			},
			Containers: make(map[string]network.EndpointResource),
		}
	}
	target := AbsenceTarget{ProjectID: candidate.ProjectID, EnvironmentID: candidate.EnvironmentID,
		ServiceID: ids.NewAt(ids.KindService, candidate.StartedAt, 8), PriorContainerID: strings.Repeat("e", 64),
		ConsumerNetwork: consumerNetwork, PrivateNetwork: privateNetwork,
		RetainedVolumes: []AbsenceVolume{{ID: candidate.DataVolumeID, Key: candidate.DataVolumeKey}}}
	daemon := &censusDocker{
		fakeDocker: engine,
		consumer:   makeNetwork(consumerNetwork, false),
		private:    makeNetwork(privateNetwork, true),
		containers: make(map[string]container.InspectResponse),
		volumes:    []volume.Volume{engine.volume},
	}
	daemon.private.IPAM.Config = []network.IPAMConfig{
		{Subnet: netip.MustParsePrefix("10.93.2.0/24"), Gateway: netip.MustParseAddr("10.93.2.1")},
	}
	return &Executor{docker: daemon, volumeRoot: base.volumeRoot}, daemon, target, candidate
}

func (*fakeDocker) ContainerList(context.Context, client.ContainerListOptions) (client.ContainerListResult, error) {
	return client.ContainerListResult{}, errors.New("unexpected census in fence test")
}

func (*fakeDocker) NetworkInspect(
	context.Context,
	string,
	client.NetworkInspectOptions,
) (client.NetworkInspectResult, error) {
	return client.NetworkInspectResult{}, errors.New("unexpected census in fence test")
}

func (*fakeDocker) VolumeList(context.Context, client.VolumeListOptions) (client.VolumeListResult, error) {
	return client.VolumeListResult{}, errors.New("unexpected census in fence test")
}
