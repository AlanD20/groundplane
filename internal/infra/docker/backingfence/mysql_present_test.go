package backingfence

import (
	"maps"
	"path"
	"strings"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingendpoint"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/moby/moby/api/types/container"
	"github.com/moby/moby/api/types/mount"
	"github.com/moby/moby/api/types/network"
)

func TestMySQLPresentOwnershipRequiresExclusiveOriginalAndDormantCandidate(t *testing.T) {
	tests := []struct {
		name   string
		stop   bool
		change func(*censusDocker, AbsenceTarget, mysqlPresentOriginal)
	}{
		{name: "serving original owns its exact alias"},
		{name: "exited original leaves an empty consumer bridge", stop: true},
		{
			name: "unreviewed writer on consumer network",
			change: func(daemon *censusDocker, _ AbsenceTarget, _ mysqlPresentOriginal) {
				daemon.joinConsumer("f", "b", "10.93.1.4")
			},
		},
		{
			name: "stable alias missing",
			change: func(daemon *censusDocker, _ AbsenceTarget, original mysqlPresentOriginal) {
				daemon.containers[original.target.ContainerID].NetworkSettings.Networks[daemon.consumer.Name].DNSNames = nil
			},
		},
		{
			name: "original owns a second network",
			change: func(daemon *censusDocker, _ AbsenceTarget, original mysqlPresentOriginal) {
				daemon.containers[original.target.ContainerID].NetworkSettings.Networks["another-bridge"] = &network.EndpointSettings{}
			},
		},
		{
			name: "original gone after a clean stop",
			stop: true,
			change: func(daemon *censusDocker, _ AbsenceTarget, original mysqlPresentOriginal) {
				delete(daemon.containers, original.target.ContainerID)
			},
		},
		{
			name: "foreign writer on original storage",
			change: func(daemon *censusDocker, _ AbsenceTarget, _ mysqlPresentOriginal) {
				addMySQLForeignCensusWriter(daemon, mount.TypeBind, "", daemon.volumes[2].Options["device"])
			},
		},
		{
			name: "unreviewed named bind reaches an ancestor",
			change: func(daemon *censusDocker, _ AbsenceTarget, _ mysqlPresentOriginal) {
				foreign := daemon.volumes[2]
				foreign.Name = "unreviewed-bind"
				foreign.Labels = nil
				foreign.Options = maps.Clone(foreign.Options)
				foreign.Options["device"] = "/"
				daemon.volumes = append(daemon.volumes, foreign)
			},
		},
	}
	for _, trial := range tests {
		t.Run(trial.name, func(t *testing.T) {
			executor, daemon, census, original := mySQLPresentCensusFixture(t, trial.stop)
			if trial.change != nil {
				trial.change(daemon, census.target, original)
			}
			receipt, err := executor.proveAbsence(t.Context(), census.target, nil, &census.direct)
			if trial.change != nil {
				if err == nil || receipt.DormantCandidateID != "" {
					t.Fatalf("ambiguous ownership produced a census: %+v %v", receipt, err)
				}
				return
			}
			if err != nil || len(receipt.ObservedVolumeIDs) != 2 ||
				receipt.DormantCandidateID != census.direct.ContainerID {
				t.Fatalf("exact MySQL ownership failed: %+v %v", receipt, err)
			}
		})
	}
}

func mySQLPresentCensusFixture(
	t *testing.T,
	stopped bool,
) (*Executor, *censusDocker, mySQLFenceCensus, mysqlPresentOriginal) {
	t.Helper()
	executor, daemon, census := mySQLAbsenceCensusFixture(t)
	key := "original-data"
	originalVolume := daemon.volumes[0]
	volumeID := ids.NewAt(ids.KindVolume, time.Now(), 10)
	originalVolume.Name = "gp_vol_" + strings.ToLower(volumeID)
	originalVolume.Labels = maps.Clone(originalVolume.Labels)
	originalVolume.Labels["com.docker.compose.volume"] = key
	originalVolume.Options = maps.Clone(originalVolume.Options)
	originalVolume.Options["device"] = path.Join(path.Dir(originalVolume.Options["device"]), key)
	originalVolume.Mountpoint = path.Join("/var/lib/docker/volumes", originalVolume.Name, "_data")
	daemon.volumes = append(daemon.volumes, originalVolume)
	census.target.RetainedVolumes = []AbsenceVolume{{ID: volumeID, Key: key}}
	target := Target{
		Engine: MySQL, ContainerID: census.target.PriorContainerID, ImageID: census.direct.ImageID, StartedAt: time.Now().UTC(),
		ProjectID: census.target.ProjectID, EnvironmentID: census.target.EnvironmentID, ServiceID: census.target.ServiceID,
		ComposeName: census.direct.ComposeName, AppliedPlanID: census.direct.AppliedPlanID,
		RenderGeneration: census.direct.RenderGeneration, DataVolumeID: volumeID, DataVolumeKey: key,
	}
	census.target.PriorContainerID = ""
	entry := container.InspectResponse{ID: target.ContainerID, Image: target.ImageID, Config: daemon.container.Config,
		HostConfig: &container.HostConfig{NetworkMode: container.NetworkMode(daemon.consumer.Name),
			RestartPolicy: container.RestartPolicy{Name: container.RestartPolicyDisabled}},
		State: &container.State{
			Status:    container.StateRunning,
			StartedAt: target.StartedAt.Format(time.RFC3339Nano),
			Running:   true,
			Pid:       42,
		},
		NetworkSettings: &container.NetworkSettings{Networks: make(map[string]*network.EndpointSettings)},
		Mounts: []container.MountPoint{
			{Type: mount.TypeVolume, Name: originalVolume.Name, Source: originalVolume.Mountpoint,
				Destination: MySQL.DataPath(), Driver: "local", RW: true},
		}}
	if stopped {
		entry.State.Status, entry.State.Running, entry.State.Pid = container.StateExited, false, 0
		entry.State.FinishedAt = target.StartedAt.Add(time.Second).Format(time.RFC3339Nano)
	} else {
		attachToNetwork(&daemon.consumer, &entry, strings.Repeat("a", 64), "10.93.1.2", backingendpoint.New(target.ServiceID))
	}
	daemon.containers[entry.ID] = entry
	state, err := inspectState(target, entry.State, entry.HostConfig.RestartPolicy)
	if err != nil {
		t.Fatal(err)
	}
	original := mysqlPresentOriginal{target: target, observed: state}
	census.direct.mysqlPrior = &original
	return executor, daemon, census, original
}
