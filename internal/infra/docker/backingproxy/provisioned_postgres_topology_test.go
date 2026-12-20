package backingproxy

import (
	"bytes"
	"context"
	"net/netip"
	"strings"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/backingprovision"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"github.com/moby/moby/api/types/container"
	"github.com/moby/moby/api/types/network"
	"github.com/moby/moby/client"
	"google.golang.org/protobuf/proto"
)

func TestManagedPostgresProvisionedTopologyRequiresExactNewServingPair(t *testing.T) {
	for _, trial := range []struct {
		name   string
		change func(*fakeDaemon)
	}{
		{name: "returns the exact sealed topology and converged listener"},
		{name: "unhealthy primary", change: func(daemon *fakeDaemon) {
			daemon.containers[daemon.selection.Destination.ContainerID].State.Health.Status = container.Unhealthy
		}},
		{name: "old primary was reused", change: func(daemon *fakeDaemon) {
			id := daemon.selection.Destination.ContainerID
			entry := daemon.containers[id]
			started, _ := time.Parse(time.RFC3339Nano, entry.State.StartedAt)
			entry.Created = started.Add(-time.Hour).Format(time.RFC3339Nano)
			daemon.containers[id] = entry
		}},
		{name: "proxy lost the stable consumer alias", change: func(daemon *fakeDaemon) {
			consumer := daemon.networks[daemon.selection.ConsumerNetwork.DockerID]
			daemon.containers[daemon.selection.Proxy.ContainerID].NetworkSettings.Networks[consumer.Name].Aliases = nil
		}},
		{name: "another stopped Backing peer still exists", change: func(daemon *fakeDaemon) {
			id := strings.Repeat("7", 64)
			daemon.containers[id] = container.InspectResponse{ID: id, Config: &container.Config{
				Labels: map[string]string{"com.groundplane.environment-id": daemon.selection.EnvironmentID},
			}}
		}},
		{name: "third container has persisted upstream attachment", change: func(daemon *fakeDaemon) {
			id := strings.Repeat("7", 64)
			daemon.containers[id] = container.InspectResponse{ID: id, HostConfig: &container.HostConfig{
				NetworkMode: container.NetworkMode(daemon.selection.UpstreamNetwork.DockerID),
			}}
		}},
	} {
		t.Run(trial.name, func(t *testing.T) {
			executor, daemon, plan, runtime, started := freshManagedPostgresFixture(t)
			if trial.change != nil {
				trial.change(daemon)
			}
			observed, err := executor.ReadProvisionedPostgresTopology(t.Context(), plan, runtime, started)
			if trial.change != nil {
				if err == nil || observed != (backingchange.ManagedPostgresTopology{}) {
					t.Fatalf("unsafe physical installation survived capture: %v", err)
				}
				return
			}
			if err != nil || observed.Primary.ContainerID != runtime.PrimaryContainer ||
				observed.Proxy.ContainerID != runtime.ProxyContainer ||
				observed.PrimaryStorage != runtime.PrimaryStorage ||
				observed.ConsumerEndpointID != daemon.selection.ConsumerEndpointID ||
				observed.PrimaryEndpointID != daemon.selection.DestinationEndpointID {
				t.Fatalf("capture lost immutable installed identities: %+v, %v", observed, err)
			}
			frame, err := executor.ObserveInstalledPostgresTopology(t.Context(), observed)
			if err != nil || !bytes.Equal(frame, daemon.before) || daemon.activations != 0 {
				t.Fatalf("installed topology could not verify a converged, read-only Envoy frame: %v", err)
			}
		})
	}
}

type freshManagedPostgresDaemon struct{ *fakeDaemon }

func (daemon freshManagedPostgresDaemon) ContainerList(ctx context.Context, options client.ContainerListOptions) (
	client.ContainerListResult, error,
) {
	result, err := daemon.fakeDaemon.ContainerList(ctx, options)
	for index := range result.Items {
		entry := daemon.containers[result.Items[index].ID]
		if entry.Config != nil {
			result.Items[index].Labels = entry.Config.Labels
		}
	}
	return result, err
}

func freshManagedPostgresFixture(
	t *testing.T,
) (*Executor, *fakeDaemon, backingprovision.ManagedPostgresProvision, ProvisionedPostgresRuntime, time.Time) {
	t.Helper()
	executor, daemon, _, reviewed := managedCandidateAddressFixture(t)
	executor.docker = freshManagedPostgresDaemon{daemon}
	selected := daemon.selection
	transition := daemon.transition
	transition.Before.Generation = 1
	daemon.transition = transition
	daemon.before = envoyFrame(t, transition.Port, transition.Before)
	daemon.current = daemon.before
	attemptAt := time.Now().UTC().Add(-time.Minute)
	planID := ids.New(ids.KindPlan)
	for index, identity := range []Runtime{selected.Destination, selected.Proxy} {
		entry := daemon.containers[identity.ContainerID]
		name := "gp-db-instance-"
		if index == 1 {
			name = "gp-db-proxy-"
		}
		entry.Created = attemptAt.Add(time.Second).Format(time.RFC3339Nano)
		entry.State.StartedAt = attemptAt.Add(2 * time.Second).Format(time.RFC3339Nano)
		entry.State.Health = &container.Health{Status: container.Healthy}
		entry.HostConfig.RestartPolicy = container.RestartPolicy{Name: container.RestartPolicyUnlessStopped}
		entry.Config.Labels["com.docker.compose.service"] = name + strings.ToLower(identity.ServiceID)
		entry.Config.Labels["com.groundplane.plan-id"] = planID
		entry.Config.Labels["com.groundplane.render-generation"] = "1"
		daemon.containers[identity.ContainerID] = entry
	}
	consumerPrefix := netip.MustParsePrefix("10.92.1.0/24")
	consumer := daemon.networks[selected.ConsumerNetwork.DockerID]
	consumer.EnableIPv4 = true
	consumer.IPAM = network.IPAM{Driver: "default", Config: []network.IPAMConfig{{
		Subnet: consumerPrefix, Gateway: consumerPrefix.Addr().Next(),
	}}}
	daemon.networks[consumer.ID] = consumer
	upstream := daemon.networks[selected.UpstreamNetwork.DockerID]
	volumeID := ids.New(ids.KindVolume)
	compose, err := (proto.MarshalOptions{Deterministic: true}).Marshal(&agentpb.ComposeArtifact{
		ArtifactId: ids.New(ids.KindConfig), OwnerKind: agentpb.ComposeOwnerKind_COMPOSE_OWNER_KIND_ENVIRONMENT,
		OwnerId: selected.EnvironmentID, ProjectName: "gp-" + strings.ToLower(selected.EnvironmentID),
		Volumes: []*agentpb.ComposeVolume{{VolumeId: volumeID, ComposeName: "db-" + strings.ToLower(volumeID)}},
	})
	if err != nil {
		t.Fatal(err)
	}
	plan := backingprovision.ManagedPostgresProvision{
		PlanID: planID, ServiceID: transition.ServiceID, ProjectID: selected.ProjectID, EnvironmentID: selected.EnvironmentID,
		Placement: workexecution.Placement{Executor: workexecution.Agent, HostID: reviewed.HostID},
		PrimaryID: selected.Destination.ServiceID, PrimaryImageID: selected.Destination.ImageID,
		ProxyID: selected.Proxy.ServiceID, ProxyImageID: selected.Proxy.ImageID, DataVolumeID: volumeID,
		ConsumerID: selected.ConsumerNetwork.ID, ConsumerSubnet: consumerPrefix,
		UpstreamID: selected.UpstreamNetwork.ID, UpstreamSubnet: upstream.IPAM.Config[0].Subnet,
		ProxyIP: upstream.Containers[selected.Proxy.ContainerID].IPv4Address.Addr(),
		SpareIP: transition.After.Upstream, Route: transition.Before, Compose: compose,
	}
	return executor, daemon, plan, ProvisionedPostgresRuntime{
		OwnerHeadRevision: 7, PrimaryContainer: selected.Destination.ContainerID, ProxyContainer: selected.Proxy.ContainerID,
		ConsumerNetwork: selected.ConsumerNetwork.DockerID, UpstreamNetwork: selected.UpstreamNetwork.DockerID,
		PrimaryStorage: backingchange.PostgresStorageIdentity{Device: 1, Inode: 2},
	}, attemptAt
}
