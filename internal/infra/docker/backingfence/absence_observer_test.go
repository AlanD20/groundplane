package backingfence

import (
	"crypto/sha256"
	"encoding/hex"
	"net/netip"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingendpoint"
	"github.com/moby/moby/api/types/container"
	"github.com/moby/moby/api/types/mount"
	"github.com/moby/moby/api/types/network"
)

func TestProveDirectOnlyCandidateAccountsForExactReadOnlyHelper(t *testing.T) {
	for _, variant := range []string{"exact", "helper writable", "foreign alias", "foreign endpoint"} {
		t.Run(variant, func(t *testing.T) {
			executor, daemon, target, original := missingFixture(t)
			target.PrivateNetwork, target.ServiceID, target.RetainedVolumes = AbsenceNetwork{}, original.ServiceID, nil
			dormant := DormantCandidate{ContainerID: original.ContainerID, ImageID: original.ImageID,
				ComposeName: original.ComposeName, AppliedPlanID: original.AppliedPlanID, RenderGeneration: original.RenderGeneration,
				ConfigSHA256: sha256.Sum256(
					[]byte("approved"),
				), Volume: AbsenceVolume{ID: original.DataVolumeID, Key: original.DataVolumeKey}}
			candidate := DirectStartedCandidate{DormantCandidate: dormant, StartedAt: original.StartedAt,
				NetworkID: daemon.consumer.ID, EndpointID: strings.Repeat("d", 64), Address: netip.MustParseAddr("10.93.1.8")}
			entry := daemon.container
			entry.State = &container.State{Status: container.StateRunning, Running: true, Pid: 20,
				StartedAt: original.StartedAt.UTC().Format(time.RFC3339Nano), FinishedAt: "0001-01-01T00:00:00Z"}
			entry.Config.Labels["com.docker.compose.config-hash"] = hex.EncodeToString(dormant.ConfigSHA256[:])
			entry.HostConfig.NetworkMode = container.NetworkMode(daemon.consumer.Name)
			entry.Mounts[0].Destination = Postgres.DataPath()
			entry.NetworkSettings = &container.NetworkSettings{Networks: map[string]*network.EndpointSettings{}}
			alias := backingendpoint.New(target.ServiceID)
			attachToNetwork(&daemon.consumer, &entry, candidate.EndpointID, candidate.Address.String(), alias)
			entry.NetworkSettings.Networks[daemon.consumer.Name].Aliases = []string{alias}
			daemon.containers[dormant.ContainerID] = entry
			if variant == "foreign endpoint" {
				candidate.EndpointID = strings.Repeat("e", 64)
			}
			if variant == "foreign alias" {
				daemon.joinConsumer("f", "e", "10.93.1.9", alias)
			}
			helperID := strings.Repeat("b", 64)
			directory := filepath.Dir(daemon.volume.Options["device"])
			daemon.containers[helperID] = container.InspectResponse{ID: helperID,
				State: &container.State{Status: container.StateRunning, Running: true},
				Config: &container.Config{
					Hostname: helperID[:12],
					Image:    "registry.example.test/agent@sha256:" + strings.Repeat("a", 64),
					Cmd: []string{
						PostgresRestoreLifecycleObserverCommand,
					},
					Labels: map[string]string{"io.groundplane.role": PostgresRestoreLifecycleObserverRole},
				},
				HostConfig: &container.HostConfig{
					NetworkMode:    "none",
					ReadonlyRootfs: true,
					CapDrop:        []string{"ALL"},
				},
				NetworkSettings: &container.NetworkSettings{},
				Mounts: []container.MountPoint{
					{Type: mount.TypeBind, Source: directory, Destination: directory, RW: variant == "helper writable"},
					{
						Type:        mount.TypeBind,
						Source:      "/var/run/docker.sock",
						Destination: "/var/run/docker.sock",
						RW:          true,
					},
				}}
			observed, err := executor.ProveDirectOnlyCandidateFromObserver(
				t.Context(),
				target,
				candidate,
				DirectCensusObserver{id: helperID},
			)
			if variant == "exact" && (err != nil || observed.DormantCandidateID != candidate.ContainerID) ||
				variant != "exact" && err == nil {
				t.Fatalf(
					"census did not distinguish exact helper, candidate and foreign writers: %+v %v",
					observed,
					err,
				)
			}
		})
	}
}
