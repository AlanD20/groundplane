package backingfence

import (
	"crypto/sha256"
	"encoding/hex"
	"net/netip"
	"strings"
	"testing"
	"time"

	"github.com/moby/moby/api/types/container"
	"github.com/moby/moby/api/types/network"
)

func TestDirectRuntimeConfirmsRetainedDockerFinishOnlyForReviewedRestart(t *testing.T) {
	stopped := time.Date(2026, 12, 6, 22, 15, 8, 11444326, time.UTC)
	started := stopped.Add(time.Minute)
	state := &container.State{StartedAt: started.Format(time.RFC3339Nano), FinishedAt: stopped.Format(time.RFC3339Nano)}
	if !directRuntimeEpochMatches(state, started, stopped) {
		t.Fatal("Docker's exact retained stop timestamp blocked attestation of the restarted original")
	}
	if directRuntimeEpochMatches(state, started, time.Time{}) ||
		directRuntimeEpochMatches(state, started, stopped.Add(-time.Second)) {
		t.Fatal("a first start or a different previous stop was accepted")
	}
	state.FinishedAt = started.Add(time.Second).Format(time.RFC3339Nano)
	if directRuntimeEpochMatches(state, started, started.Add(time.Second)) {
		t.Fatal("a current process exit was accepted as past lifecycle evidence")
	}
	state.FinishedAt = time.Time{}.Format(time.RFC3339Nano)
	if !directRuntimeEpochMatches(state, started, time.Time{}) || !directRuntimeEpochMatches(state, started, stopped) {
		t.Fatal("an engine that clears the old finish was rejected")
	}
}

func TestProveDirectAbsenceExemptsOnlyTheExactDormantCandidate(t *testing.T) {
	for _, test := range []struct {
		name   string
		mutate func(*censusDocker, AbsenceTarget, DormantCandidate)
	}{
		{name: "verified candidate"},
		{name: "started previously", mutate: func(daemon *censusDocker, _ AbsenceTarget, _ DormantCandidate) {
			daemon.container.State.StartedAt = "2026-12-06T12:30:00Z"
		}},
		{name: "claimed consumer membership", mutate: func(daemon *censusDocker, _ AbsenceTarget, candidate DormantCandidate) {
			daemon.consumer.Containers[candidate.ContainerID] = network.EndpointResource{}
		}},
		{name: "assigned address", mutate: func(daemon *censusDocker, _ AbsenceTarget, _ DormantCandidate) {
			daemon.container.NetworkSettings.Networks[daemon.consumer.Name].IPAddress = netip.MustParseAddr("10.93.1.8")
		}},
		{name: "unlisted candidate volume", mutate: func(daemon *censusDocker, _ AbsenceTarget, _ DormantCandidate) {
			daemon.volumes = nil
		}},
		{name: "changed candidate bind", mutate: func(daemon *censusDocker, _ AbsenceTarget, _ DormantCandidate) {
			daemon.volume.Options["device"] += "-different"
		}},
		{name: "second container using same volume", mutate: func(daemon *censusDocker, _ AbsenceTarget, candidate DormantCandidate) {
			foreign := daemon.containers[candidate.ContainerID]
			foreign.ID, foreign.Config = strings.Repeat("f", 64), &container.Config{}
			daemon.containers[foreign.ID] = foreign
		}},
		{name: "changed Compose configuration", mutate: func(daemon *censusDocker, _ AbsenceTarget, _ DormantCandidate) {
			daemon.container.Config.Labels["com.docker.compose.config-hash"] = strings.Repeat("a", 64)
		}},
	} {
		t.Run(test.name, func(t *testing.T) {
			executor, daemon, target, original := missingFixture(t)
			target.PrivateNetwork, target.ServiceID, target.RetainedVolumes = AbsenceNetwork{}, original.ServiceID, nil
			candidate := DormantCandidate{ContainerID: original.ContainerID, ImageID: original.ImageID,
				ComposeName: original.ComposeName, AppliedPlanID: original.AppliedPlanID, RenderGeneration: original.RenderGeneration,
				ConfigSHA256: sha256.Sum256([]byte("approved dormant configuration")),
				Volume:       AbsenceVolume{ID: original.DataVolumeID, Key: original.DataVolumeKey}}
			daemon.container.Config.Labels["com.docker.compose.config-hash"] = hex.EncodeToString(
				candidate.ConfigSHA256[:],
			)
			daemon.container.State = &container.State{Status: container.StateCreated,
				StartedAt: "0001-01-01T00:00:00Z", FinishedAt: "0001-01-01T00:00:00Z"}
			daemon.container.HostConfig.NetworkMode = container.NetworkMode(daemon.consumer.Name)
			daemon.container.NetworkSettings = &container.NetworkSettings{
				Networks: map[string]*network.EndpointSettings{
					daemon.consumer.Name: {NetworkID: daemon.consumer.ID},
				},
			}
			daemon.container.Mounts[0].Destination = Postgres.DataPath()
			daemon.containers[candidate.ContainerID] = daemon.container
			if test.mutate != nil {
				test.mutate(daemon, target, candidate)
			}
			observed, err := executor.ProveDirectAbsence(t.Context(), target, candidate)
			if test.mutate == nil {
				if err != nil || observed.DormantCandidateID != candidate.ContainerID ||
					observed.IsolatedCandidateID != "" ||
					len(observed.ObservedVolumeIDs) != 1 ||
					observed.ObservedVolumeIDs[0] != candidate.Volume.ID {
					t.Fatalf("verified dormant candidate was not positively censused: %+v, %v", observed, err)
				}
				if _, err := executor.ProveAbsence(t.Context(), target); err == nil {
					t.Fatal("absence passed without separately authorized candidate scope")
				}
			} else if err == nil || observed.DormantCandidateID != "" {
				t.Fatalf("unsafe candidate received absence evidence: %+v, %v", observed, err)
			}
		})
	}
}
