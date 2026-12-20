package backingproxy

import (
	"bytes"
	"encoding/hex"
	"strings"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/ids"
)

func TestManagedPostgresInstalledObservationRechecksExactPrimaryAndProxy(t *testing.T) {
	for _, trial := range []struct {
		name   string
		change func(*fakeDaemon)
	}{
		{name: "returns both live and restart observation"},
		{name: "proxy serves a different epoch", change: func(daemon *fakeDaemon) { daemon.current = daemon.after }},
		{name: "consumer alias becomes ambiguous during observation", change: func(daemon *fakeDaemon) {
			daemon.afterObservation = (*fakeDaemon).addDuplicateAlias
		}},
		{name: "primary is physically replaced after observation", change: func(daemon *fakeDaemon) {
			daemon.afterObservation = func(daemon *fakeDaemon) {
				runtime := daemon.containers[daemon.selection.Destination.ContainerID]
				runtime.State.StartedAt = daemon.selection.Destination.StartedAt.Add(time.Second).Format(time.RFC3339Nano)
			}
		}},
		{name: "proxy upstream endpoint changes during observation", change: func(daemon *fakeDaemon) {
			daemon.afterObservation = func(daemon *fakeDaemon) {
				bridge := daemon.networks[daemon.selection.UpstreamNetwork.DockerID]
				proxyID := daemon.selection.Proxy.ContainerID
				member := bridge.Containers[proxyID]
				member.EndpointID = strings.Repeat("4", 64)
				bridge.Containers[proxyID] = member
				daemon.containers[proxyID].NetworkSettings.Networks[bridge.Name].EndpointID = member.EndpointID
			}
		}},
	} {
		t.Run(trial.name, func(t *testing.T) {
			executor, daemon, topology := managedInstalledObservationFixture(t)
			if trial.change != nil {
				trial.change(daemon)
			}
			frame, err := executor.ObserveInstalledPostgresTopology(t.Context(), topology)
			if trial.change == nil && (err != nil || !bytes.Equal(frame, daemon.before)) {
				t.Fatalf("whole live and restart observation did not match the reviewed listener: %v", err)
			}
			if trial.change != nil && (err == nil || frame != nil) {
				t.Fatalf("installed topology accepted unproved or replaced runtime: %v", err)
			}
			if daemon.activations != 0 || daemon.admissions != 0 {
				t.Fatal("an installation observation attempted to switch the listener")
			}
		})
	}
}

func managedInstalledObservationFixture(t *testing.T) (*Executor, *fakeDaemon, backingchange.ManagedPostgresTopology) {
	t.Helper()
	executor, daemon, _, reviewed := managedCandidateAddressFixture(t)
	selected, transition := daemon.selection, daemon.transition
	proxy, primary := selected.Proxy, selected.Destination
	proxy.ComposeName = "gp-db-proxy-" + strings.ToLower(proxy.ServiceID)
	primary.ComposeName = "gp-db-instance-" + strings.ToLower(primary.ServiceID)
	daemon.containers[proxy.ContainerID].Config.Labels["com.docker.compose.service"] = proxy.ComposeName
	daemon.containers[primary.ContainerID].Config.Labels["com.docker.compose.service"] = primary.ComposeName
	bridge := daemon.networks[selected.UpstreamNetwork.DockerID]
	upstream := bridge.Containers[proxy.ContainerID]
	seal, err := transition.Seal()
	if err != nil {
		t.Fatal(err)
	}
	digest := seal.BeforeDigest()
	topology := backingchange.ManagedPostgresTopology{
		ServiceID: transition.ServiceID, OwnerHeadRevision: 1, RenderGeneration: primary.RenderGeneration,
		HostID: reviewed.HostID, Proxy: backingchange.ManagedEndpointProxy(proxy),
		Primary: backingchange.FenceTarget{
			Engine: backingchange.Postgres, ProjectID: selected.ProjectID, EnvironmentID: selected.EnvironmentID,
			ServiceID: primary.ServiceID, ContainerID: primary.ContainerID, StartedAt: primary.StartedAt, ImageID: primary.ImageID,
			ComposeName: primary.ComposeName, AppliedPlanID: primary.AppliedPlanID, RenderGeneration: primary.RenderGeneration,
			DataVolumeID: ids.New(
				ids.KindVolume,
			), DataVolumeKey: "managed-data", RestartPolicy: backingchange.RestartPolicy{Name: "no"},
		},
		PrimaryStorage:    backingchange.PostgresStorageIdentity{Device: 1, Inode: 2},
		PrimaryArtifactID: ids.New(ids.KindConfig), PrimaryArtifactSHA256: strings.Repeat("5", 64),
		PrimaryEndpointID: selected.DestinationEndpointID,
		ConsumerNetwork: backingchange.ManagedEndpointNetwork(
			selected.ConsumerNetwork,
		), ConsumerEndpointID: selected.ConsumerEndpointID,
		ConsumerIP: selected.ConsumerIP, UpstreamNetwork: backingchange.ManagedEndpointNetwork(selected.UpstreamNetwork),
		UpstreamSubnet: bridge.IPAM.Config[0].Subnet, ProxyUpstreamEndpointID: upstream.EndpointID, ProxyUpstreamIP: upstream.IPv4Address.Addr(),
		SpareIP: transition.After.Upstream, Route: transition.Before, Port: transition.Port, ConfigSHA256: hex.EncodeToString(digest[:]),
	}
	if err := topology.Validate(); err != nil {
		t.Fatal(err)
	}
	return executor, daemon, topology
}
