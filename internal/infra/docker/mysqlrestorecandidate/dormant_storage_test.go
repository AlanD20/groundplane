package mysqlrestorecandidate

import (
	"net/netip"
	"strings"
	"testing"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/moby/moby/api/types/container"
	"github.com/moby/moby/api/types/mount"
	"github.com/moby/moby/api/types/network"
)

func TestMySQLDormantStorageRequiresExactUnstartedMountAndEndpoint(t *testing.T) {
	request := fixtureRequest()
	target := StorageTarget{BackingServiceID: ids.New(ids.KindProject), EnvironmentID: ids.New(ids.KindEnvironment),
		CandidateVolumeID: ids.New(ids.KindVolume)}
	proof := StorageTransferEvidence{
		Intent:       StorageTransferIntent{Target: target},
		DockerVolume: managedStorageName(target.CandidateVolumeID),
	}
	binding := DormantManagedStorage{ContainerID: strings.Repeat("a", 64), PlanID: ids.New(ids.KindPlan),
		ComposeProject: "gp-backing-exact", ComposeService: "replacement", ConsumerNetwork: "gp-net-expected",
		ComposeConfigHash: strings.Repeat("b", 64), ConsumerNetworkID: strings.Repeat("c", 64),
		ConfigImage: request.ImageReference, RenderGeneration: 2}
	docker := container.InspectResponse{ID: binding.ContainerID, Image: request.ImageID,
		Config: &container.Config{
			Image: binding.ConfigImage,
			Labels: map[string]string{managedLabel: "true", typeLabel: "service",
				"com.groundplane.project-id": target.BackingServiceID, "com.groundplane.environment-id": target.EnvironmentID,
				"com.groundplane.service-id": request.ServiceID, "com.groundplane.plan-id": binding.PlanID,
				"com.groundplane.render-generation": "2",
				"com.docker.compose.project":        binding.ComposeProject, "com.docker.compose.service": binding.ComposeService,
				"com.docker.compose.config-hash": binding.ComposeConfigHash},
		},
		State: &container.State{
			Status:     "created",
			StartedAt:  "0001-01-01T00:00:00Z",
			FinishedAt: "0001-01-01T00:00:00Z",
		},
		HostConfig: &container.HostConfig{NetworkMode: container.NetworkMode(binding.ConsumerNetwork)},
		Mounts: []container.MountPoint{
			{Type: mount.TypeVolume, Name: proof.DockerVolume, Destination: dataPath, RW: true},
		},
		NetworkSettings: &container.NetworkSettings{Networks: map[string]*network.EndpointSettings{
			binding.ConsumerNetwork: {},
		}}}
	if !matchesDormantTransferContainer(docker, request, proof, binding) {
		t.Fatal("rejected the exact unstarted dormant container")
	}
	for _, test := range []struct {
		name   string
		change func() func()
	}{
		{"substituted volume", func() func() {
			docker.Mounts[0].Name = "foreign"
			return func() { docker.Mounts[0].Name = proof.DockerVolume }
		}},
		{"different Compose hash", func() func() {
			docker.Config.Labels["com.docker.compose.config-hash"] = strings.Repeat("f", 64)
			return func() { docker.Config.Labels["com.docker.compose.config-hash"] = binding.ComposeConfigHash }
		}},
		{"active endpoint", func() func() {
			endpoint := docker.NetworkSettings.Networks[binding.ConsumerNetwork]
			endpoint.IPAddress = netip.MustParseAddr("10.21.8.4")
			return func() { endpoint.IPAddress = netip.Addr{} }
		}},
		{"earlier start", func() func() {
			docker.State.StartedAt = "2026-12-06T08:30:00Z"
			return func() { docker.State.StartedAt = "0001-01-01T00:00:00Z" }
		}},
	} {
		t.Run(test.name, func(t *testing.T) {
			restore := test.change()
			defer restore()
			if matchesDormantTransferContainer(docker, request, proof, binding) {
				t.Fatal("incorrect dormant storage binding was accepted")
			}
		})
	}
}
