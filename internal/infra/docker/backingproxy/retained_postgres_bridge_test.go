package backingproxy

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"maps"
	"net/netip"
	"strings"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/backingendpoint"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/moby/moby/api/types/container"
	"github.com/moby/moby/api/types/network"
)

func TestRollbackTopologyAcceptsOnlyTheExactStoppedSpareAttachment(t *testing.T) {
	for _, trial := range []struct {
		name   string
		change func(*fakeDaemon, backingchange.ManagedPostgresTopology)
	}{
		{name: "configured spare with no live endpoint"},
		{name: "unexpected third live bridge member", change: func(daemon *fakeDaemon, prior backingchange.ManagedPostgresTopology) {
			bridge := daemon.networks[prior.UpstreamNetwork.DockerID]
			bridge.Containers[prior.Primary.ContainerID] = network.EndpointResource{
				EndpointID: prior.PrimaryEndpointID, IPv4Address: netip.PrefixFrom(prior.Route.Upstream, prior.UpstreamSubnet.Bits()),
			}
		}},
		{name: "original restart enabled after reading Envoy", change: func(daemon *fakeDaemon, prior backingchange.ManagedPostgresTopology) {
			daemon.afterObservation = func(daemon *fakeDaemon) {
				daemon.containers[prior.Primary.ContainerID].HostConfig.RestartPolicy.Name = container.RestartPolicyAlways
			}
		}},
		{name: "unexpected configured address", change: func(daemon *fakeDaemon, prior backingchange.ManagedPostgresTopology) {
			bridge := daemon.networks[prior.UpstreamNetwork.DockerID]
			daemon.containers[prior.Primary.ContainerID].NetworkSettings.Networks[bridge.Name].IPAMConfig.IPv4Address = prior.SpareIP
		}},
		{name: "unrelated stopped container still claims bridge", change: func(daemon *fakeDaemon, prior backingchange.ManagedPostgresTopology) {
			id := strings.Repeat("6", 64)
			daemon.containers[id] = container.InspectResponse{ID: id, HostConfig: &container.HostConfig{
				NetworkMode: container.NetworkMode(prior.UpstreamNetwork.DockerID),
			}}
		}},
	} {
		t.Run(trial.name, func(t *testing.T) {
			executor, daemon, current := managedInstalledObservationFixture(t)
			prior, stoppedAt := addManagedStoppedSpare(t, daemon, current)
			if trial.change != nil {
				trial.change(daemon, prior)
			}
			frame, err := executor.ObservePostgresRollbackTopology(t.Context(), current, prior, stoppedAt)
			if trial.change == nil {
				if err != nil || !bytes.Equal(frame, daemon.before) {
					t.Fatalf("the exact fenced spare blocked rollback: %v", err)
				}
				if _, err := executor.ObserveInstalledPostgresTopology(t.Context(), current); err == nil {
					t.Fatal("ordinary topology read accepted a claimed spare without rollback authority")
				}
			} else if err == nil || frame != nil {
				t.Fatalf("unexpected bridge or runtime accepted: %v", err)
			}
			if daemon.admissions != 0 || daemon.activations != 0 {
				t.Fatal("preflight changed the serving route")
			}
		})
	}
}

func addManagedStoppedSpare(
	t *testing.T,
	daemon *fakeDaemon,
	current backingchange.ManagedPostgresTopology,
) (backingchange.ManagedPostgresTopology, time.Time) {
	t.Helper()
	prior := current
	prior.Primary.ContainerID, prior.PrimaryEndpointID = strings.Repeat("7", 64), strings.Repeat("8", 64)
	prior.Primary.ServiceID = ids.New(ids.KindService)
	prior.Primary.ComposeName = "gp-db-instance-" + strings.ToLower(prior.Primary.ServiceID)
	prior.Primary.StartedAt = current.Primary.StartedAt.Add(-time.Hour)
	prior.PrimaryStorage.Inode++
	prior.SpareIP, prior.Route.Upstream = current.Route.Upstream, current.SpareIP
	prior.Route.ReleaseID = ids.New(ids.KindDeployment)
	prior.Route.Generation--
	rendered, err := backingendpoint.RenderManagedProxy(
		prior.Route.ReleaseID,
		prior.Route.Generation,
		prior.Port,
		prior.Route.Upstream,
	)
	if err != nil {
		t.Fatal(err)
	}
	digest := sha256.Sum256(rendered)
	prior.ConfigSHA256 = hex.EncodeToString(digest[:])
	labels := maps.Clone(daemon.containers[current.Primary.ContainerID].Config.Labels)
	labels["com.groundplane.service-id"] = prior.Primary.ServiceID
	labels["com.docker.compose.service"] = prior.Primary.ComposeName
	bridge := daemon.networks[prior.UpstreamNetwork.DockerID]
	stoppedAt := current.Primary.StartedAt.Add(-time.Minute)
	daemon.containers[prior.Primary.ContainerID] = container.InspectResponse{
		ID: prior.Primary.ContainerID, Image: prior.Primary.ImageID, Config: &container.Config{Labels: labels},
		State: &container.State{
			Status:     container.StateExited,
			StartedAt:  prior.Primary.StartedAt.Format(time.RFC3339Nano),
			FinishedAt: stoppedAt.Format(time.RFC3339Nano),
		},
		HostConfig: &container.HostConfig{NetworkMode: container.NetworkMode(bridge.Name),
			RestartPolicy: container.RestartPolicy{Name: container.RestartPolicyDisabled}},
		NetworkSettings: &container.NetworkSettings{Networks: map[string]*network.EndpointSettings{
			bridge.Name: {
				NetworkID:  bridge.ID,
				IPAMConfig: &network.EndpointIPAMConfig{IPv4Address: prior.Route.Upstream},
			},
		}},
	}
	return prior, stoppedAt
}
