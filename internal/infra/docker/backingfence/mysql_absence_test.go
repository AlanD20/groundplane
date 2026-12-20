package backingfence

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"net/netip"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/moby/moby/api/types/container"
	"github.com/moby/moby/api/types/mount"
	"github.com/moby/moby/api/types/network"
	"github.com/moby/moby/api/types/volume"
)

func TestMySQLMissingPrimaryCensusAcceptsOnlyReviewedApplicationPeers(t *testing.T) {
	executor, daemon, census := mySQLAbsenceCensusFixture(t)
	owner := executionplan.MySQLFenceConsumer{AttachID: ids.New(ids.KindAttach), TenantID: ids.New(ids.KindTenant),
		ProjectID: ids.New(
			ids.KindProject,
		), EnvironmentID: ids.New(ids.KindEnvironment), ServiceID: ids.New(ids.KindService)}
	stopped := owner
	stopped.AttachID = ids.New(ids.KindAttach)
	stopped.ServiceID = ids.New(ids.KindService)
	census.direct.mysqlConsumers = []executionplan.MySQLFenceConsumer{owner, stopped}
	id := daemon.joinConsumer("f", "b", "10.93.1.4")
	peer := daemon.containers[id]
	peer.State.Running = true
	peer.Config.Labels = map[string]string{
		"com.groundplane.managed": "true", "com.groundplane.kind": "service",
		"com.groundplane.tenant-id": owner.TenantID, "com.groundplane.project-id": owner.ProjectID,
		"com.groundplane.environment-id": owner.EnvironmentID, "com.groundplane.service-id": owner.ServiceID,
		"com.docker.compose.project": "gp-" + strings.ToLower(
			owner.EnvironmentID,
		), "com.docker.compose.oneoff": "False",
	}
	daemon.containers[id] = peer
	read := func() ([]string, []string, error) {
		proof, err := executor.proveBoundMySQLAbsence(t.Context(), census, func(context.Context) error { return nil })
		return proof.CheckedAttachIDs, proof.CheckedConsumerIDs, err
	}
	attach, peers, err := read()
	if err != nil || !slices.Equal(attach, []string{owner.AttachID, stopped.AttachID}) ||
		!slices.Equal(peers, []string{id}) {
		t.Fatalf("the reviewed bridge did not preserve running and stopped consumers: %v %v %v", attach, peers, err)
	}
	peer.Config.Labels["com.groundplane.project-id"] = ids.New(ids.KindProject)
	if _, _, err := read(); err == nil {
		t.Fatal("foreign project label was accepted for a reviewed Service")
	}
	peer.Config.Labels["com.groundplane.project-id"] = owner.ProjectID
	daemon.joinConsumer("e", "9", "10.93.1.5")
	if _, _, err := read(); err == nil {
		t.Fatal("unexpected bridge member was accepted alongside a reviewed consumer")
	}
}

func TestMySQLMissingPrimaryCensusOnlyAdmitsExactDormantAndStoppedPrivateSource(t *testing.T) {
	for _, trial := range []struct {
		name string
		edit func(*censusDocker, mySQLFenceCensus)
	}{
		{name: "verified absent original"},
		{name: "original still exists", edit: func(daemon *censusDocker, census mySQLFenceCensus) {
			daemon.containers[census.target.PriorContainerID] = daemon.container
		}},
		{name: "dormant candidate previously started", edit: func(daemon *censusDocker, _ mySQLFenceCensus) {
			daemon.container.State.StartedAt = "2026-12-06T12:30:00Z"
		}},
		{name: "dormant data is a PostgreSQL mount", edit: func(daemon *censusDocker, _ mySQLFenceCensus) {
			daemon.container.Mounts[0].Destination = Postgres.DataPath()
		}},
		{name: "dormant config changed", edit: func(daemon *censusDocker, _ mySQLFenceCensus) {
			daemon.container.Config.Labels["com.docker.compose.config-hash"] = strings.Repeat("b", 64)
		}},
		{name: "dormant endpoint active", edit: func(daemon *censusDocker, _ mySQLFenceCensus) {
			daemon.container.NetworkSettings.Networks[daemon.consumer.Name].IPAddress = netip.MustParseAddr("10.93.1.8")
		}},
		{name: "private source restarted", edit: func(daemon *censusDocker, census mySQLFenceCensus) {
			daemon.containers[census.direct.mysql.containerID].State.Running = true
		}},
		{name: "private source auto restarts", edit: func(daemon *censusDocker, census mySQLFenceCensus) {
			daemon.containers[census.direct.mysql.containerID].HostConfig.RestartPolicy.Name = "always"
		}},
		{name: "private source generation changed", edit: func(daemon *censusDocker, census mySQLFenceCensus) {
			daemon.containers[census.direct.mysql.containerID].State.FinishedAt = "2026-12-06T13:02:00Z"
		}},
		{name: "private data volume replaced", edit: func(daemon *censusDocker, _ mySQLFenceCensus) {
			daemon.volumes[1].CreatedAt = "2026-12-06T13:02:00Z"
		}},
		{name: "private data volume missing", edit: func(daemon *censusDocker, _ mySQLFenceCensus) {
			daemon.volumes = daemon.volumes[:1]
		}},
		{name: "foreign writer on the same plain volume", edit: func(daemon *censusDocker, census mySQLFenceCensus) {
			addMySQLForeignCensusWriter(daemon, mount.TypeVolume, census.direct.mysql.dataVolume, census.direct.mysql.mountpoint)
		}},
		{name: "foreign writer bind bypasses private Docker volume name", edit: func(daemon *censusDocker, census mySQLFenceCensus) {
			addMySQLForeignCensusWriter(daemon, mount.TypeBind, "", census.direct.mysql.mountpoint)
		}},
		{name: "foreign writer binds ancestor of adopted managed volume", edit: func(daemon *censusDocker, _ mySQLFenceCensus) {
			addMySQLForeignCensusWriter(daemon, mount.TypeBind, "", "/")
		}},
		{name: "unknown network member", edit: func(daemon *censusDocker, _ mySQLFenceCensus) {
			daemon.joinConsumer("f", "b", "10.93.1.4")
		}},
		{name: "foreign consumer network replacement", edit: func(daemon *censusDocker, _ mySQLFenceCensus) {
			daemon.consumer.ID = strings.Repeat("f", 64)
		}},
	} {
		t.Run(trial.name, func(t *testing.T) {
			executor, daemon, census := mySQLAbsenceCensusFixture(t)
			if trial.edit != nil {
				trial.edit(daemon, census)
			}
			calls := 0
			observed, err := executor.proveBoundMySQLAbsence(t.Context(), census, func(context.Context) error {
				calls++
				return nil
			})
			if trial.edit == nil {
				if err != nil || observed.DormantCandidateID != census.direct.ContainerID ||
					observed.ConsumerDockerID != census.target.ConsumerNetwork.DockerID ||
					observed.PriorContainerID != census.target.PriorContainerID ||
					len(observed.ObservedVolumeIDs) != 1 ||
					observed.ObservedVolumeIDs[0] != census.direct.Volume.ID ||
					len(observed.CheckedConsumerIDs) != 0 ||
					calls != 2 {
					t.Fatalf("the exact closed scope did not produce a positive read-only proof: %+v %v", observed, err)
				}
			} else if err == nil || observed.DormantCandidateID != "" {
				t.Fatalf("ambiguous census produced an unsafe proof: %+v %v", observed, err)
			}
		})
	}
}

func TestMySQLMissingPrimaryCensusRechecksStorageAndTopologyAfterEnumeration(t *testing.T) {
	for _, mutate := range []func(*censusDocker, mySQLFenceCensus) error{
		func(_ *censusDocker, _ mySQLFenceCensus) error { return errors.New("adopted inode changed") },
		func(daemon *censusDocker, _ mySQLFenceCensus) error {
			daemon.joinConsumer("f", "b", "10.93.1.4")
			return nil
		},
		func(daemon *censusDocker, census mySQLFenceCensus) error {
			daemon.containers[census.target.PriorContainerID] = daemon.container
			return nil
		},
	} {
		executor, daemon, census := mySQLAbsenceCensusFixture(t)
		calls := 0
		_, err := executor.proveBoundMySQLAbsence(t.Context(), census, func(context.Context) error {
			calls++
			if calls == 2 {
				return mutate(daemon, census)
			}
			return nil
		})
		if err == nil || calls != 2 {
			t.Fatal("census accepted storage or topology that changed during readback")
		}
	}
}

func mySQLAbsenceCensusFixture(t *testing.T) (*Executor, *censusDocker, mySQLFenceCensus) {
	t.Helper()
	executor, daemon, target, original := missingFixture(t)
	target.PrivateNetwork, target.ServiceID, target.RetainedVolumes = AbsenceNetwork{}, original.ServiceID, nil
	dormant := DormantCandidate{ContainerID: original.ContainerID, ImageID: original.ImageID,
		ComposeName: original.ComposeName, AppliedPlanID: original.AppliedPlanID, RenderGeneration: original.RenderGeneration,
		ConfigSHA256: sha256.Sum256(
			[]byte("exact adopted MySQL configuration"),
		), Volume: AbsenceVolume{ID: original.DataVolumeID,
			Key: original.DataVolumeKey}}
	daemon.container.Config.Labels["com.docker.compose.config-hash"] = hex.EncodeToString(dormant.ConfigSHA256[:])
	daemon.container.State = &container.State{Status: container.StateCreated,
		StartedAt: "0001-01-01T00:00:00Z", FinishedAt: "0001-01-01T00:00:00Z"}
	daemon.container.HostConfig.NetworkMode = container.NetworkMode(daemon.consumer.Name)
	daemon.container.NetworkSettings = &container.NetworkSettings{Networks: map[string]*network.EndpointSettings{
		daemon.consumer.Name: {NetworkID: daemon.consumer.ID},
	}}
	daemon.containers[dormant.ContainerID] = daemon.container
	source := mysqlCensusSource{containerID: strings.Repeat("1", 64), dataVolume: "gp-mysql-green-restore-data",
		privateID: daemon.private.ID, privateName: daemon.private.Name, imageID: original.ImageID,
		mountpoint: "/var/lib/docker/volumes/gp-mysql-green-restore-data/_data", createdAt: original.StartedAt.Format(time.RFC3339Nano),
		startedAt: original.StartedAt.Add(-time.Hour), finishedAt: original.StartedAt.Add(-time.Minute)}
	daemon.volumes = append(daemon.volumes, volume.Volume{Name: source.dataVolume, Driver: "local", Scope: "local",
		Mountpoint: source.mountpoint, CreatedAt: source.createdAt, Labels: map[string]string{"com.groundplane.service-id": original.ServiceID}})
	daemon.containers[source.containerID] = container.InspectResponse{ID: source.containerID, Image: source.imageID,
		Config: &container.Config{Labels: map[string]string{"com.groundplane.service-id": original.ServiceID}},
		State: &container.State{Status: container.StateExited, StartedAt: source.startedAt.Format(time.RFC3339Nano),
			FinishedAt: source.finishedAt.Format(time.RFC3339Nano)},
		HostConfig: &container.HostConfig{NetworkMode: container.NetworkMode(source.privateID),
			RestartPolicy: container.RestartPolicy{Name: container.RestartPolicyDisabled}},
		NetworkSettings: &container.NetworkSettings{Networks: map[string]*network.EndpointSettings{
			source.privateName: {NetworkID: source.privateID},
		}}, Mounts: []container.MountPoint{{Type: mount.TypeVolume, Name: source.dataVolume, Source: source.mountpoint, RW: true}}}
	return executor, daemon, mySQLFenceCensus{
		target: target,
		direct: directCensusCandidate{DormantCandidate: dormant, mysql: &source},
	}
}

func addMySQLForeignCensusWriter(daemon *censusDocker, kind mount.Type, name, source string) {
	id := strings.Repeat("f", 64)
	daemon.containers[id] = container.InspectResponse{ID: id, Config: &container.Config{},
		State: &container.State{Status: container.StateRunning}, NetworkSettings: &container.NetworkSettings{},
		Mounts: []container.MountPoint{{Type: kind, Name: name, Source: source, RW: true}}}
}
