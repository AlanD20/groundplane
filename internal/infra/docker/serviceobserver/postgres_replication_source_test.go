package serviceobserver

import (
	"context"
	"encoding/hex"
	"path"
	"strings"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/environmentpath"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/serviceobservation"
	"github.com/AlanD20/groundplane/internal/infra/docker/composehelper"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"github.com/moby/moby/api/types/container"
	"github.com/moby/moby/api/types/mount"
	"github.com/moby/moby/api/types/volume"
	"github.com/moby/moby/client"
)

func TestObservePostgresReplicationSourceRequiresStableOwnedStorage(t *testing.T) {
	for _, mode := range []string{"direct", "managed primary", "no healthcheck", "unhealthy", "missing health",
		"shadow mount", "foreign volume", "changed private inode", "changed boot", "changed config", "changed mount", "wrong PGDATA"} {
		t.Run(mode, func(t *testing.T) {
			request := readRequest()
			target := request.Targets[0]
			target.ReleaseId, target.RuntimeRole, target.Slot = "", "backing", ""
			if mode == "managed primary" {
				target.ServiceId = ids.New(ids.KindService)
				target.Workloads[0].ComposeName = "serving-db"
			}
			boot := time.Date(2026, 8, 24, 12, 0, 0, 123, time.UTC)
			const volumeRoot = "/groundplane-volume-fixture"
			id, image, config := strings.Repeat("a", 64), "sha256:"+strings.Repeat("b", 64), strings.Repeat("c", 64)
			probe := &agentpb.PostgresGenerationProbe{
				ArtifactId: ids.New(ids.KindConfig), ProjectId: ids.New(ids.KindProject),
				ComposeProject: "gp-" + strings.ToLower(target.EnvironmentId), ContainerId: id, LocalImageId: image,
				ReplicationSource: &agentpb.PostgresReplicationSourceVolume{
					VolumeId:  ids.New(ids.KindVolume),
					VolumeKey: "pgdata",
				},
			}
			target.PostgresGenerationProbe = probe
			volumeName := "gp_vol_" + strings.ToLower(probe.ReplicationSource.VolumeId)
			mountpoint := "/docker/volumes/" + volumeName + "/_data"
			destination := backingchange.Postgres.DataPath()
			labels := readLabels(target, 1)
			delete(labels, "com.groundplane.runtime-role")
			labels["com.groundplane.project-id"] = probe.ProjectId
			labels["com.docker.compose.project"] = probe.ComposeProject
			labels["com.docker.compose.config-hash"] = config
			engine := &replicationSourceReadEngine{readEngine: &readEngine{}}
			engine.add(id, labels, &container.State{
				Status: container.StateRunning, Running: true, StartedAt: boot.Format(time.RFC3339Nano), Pid: 42,
				Health: &container.Health{Status: container.Healthy},
			})
			inspected := engine.inspects[id]
			inspected.Container.Image, inspected.Container.HostConfig = image, &container.HostConfig{}
			inspected.Container.Mounts = []container.MountPoint{
				{
					Type:        mount.TypeVolume,
					Name:        volumeName,
					Source:      mountpoint,
					Destination: destination,
					Driver:      "local",
					RW:          true,
				},
			}
			directory, err := environmentpath.Derive(
				volumeRoot,
				environmentpath.Scope{ProjectKind: environmentpath.ProjectKindBacking,
					ProjectID: probe.ProjectId, EnvironmentID: target.EnvironmentId},
			)
			if err != nil {
				t.Fatal(err)
			}
			engine.volume = volume.Volume{Name: volumeName, Driver: "local", Scope: "local", Mountpoint: mountpoint,
				Options: map[string]string{
					"type":   "none",
					"o":      "bind",
					"device": path.Join(directory, probe.ReplicationSource.VolumeKey),
				},
				Labels: map[string]string{"com.groundplane.managed": "true", "com.groundplane.kind": "volume",
					"com.groundplane.project-id": probe.ProjectId, "com.groundplane.environment-id": target.EnvironmentId,
					"com.docker.compose.project": probe.ComposeProject, "com.docker.compose.volume": probe.ReplicationSource.VolumeKey},
			}
			switch mode {
			case "no healthcheck":
				inspected.Container.State.Health = nil
			case "unhealthy":
				inspected.Container.State.Health.Status = container.Unhealthy
			case "missing health":
				inspected.Container.State.Health = nil
				inspected.Container.Config.Healthcheck = &container.HealthConfig{Test: []string{"CMD", "pg_isready"}}
			case "shadow mount":
				inspected.Container.Mounts = append(
					inspected.Container.Mounts,
					container.MountPoint{Type: mount.TypeBind, Destination: destination + "/pg_wal"},
				)
			case "foreign volume":
				engine.volume.Options["device"] = "/foreign/pgdata"
			case "wrong PGDATA":
				inspected.Container.Config.Env = append(inspected.Container.Config.Env, "PGDATA=/unreviewed/data")
			}
			engine.inspects[id] = inspected
			observer, err := NewWithPostgresAbsence(engine, volumeRoot)
			if err != nil {
				t.Fatal(err)
			}
			storageReads := 0
			observer.postgresSource.readStorage = func(_ context.Context, root string, source backingchange.FenceTarget) (composehelper.PostgresDataIdentity, error) {
				storageReads++
				if root != volumeRoot || source.ContainerID != id || source.ServiceID != target.ServiceId ||
					source.DataVolumeID != probe.ReplicationSource.VolumeId {
					t.Fatal("data path escaped its exact observed runtime")
				}
				storage := composehelper.PostgresDataIdentity{Device: 5, Inode: 80}
				switch mode {
				case "changed private inode":
					if storageReads == 2 {
						storage.Inode++
					}
				case "changed boot":
					engine.inspects[id].Container.State.StartedAt = boot.Add(time.Second).Format(time.RFC3339Nano)
				case "changed config":
					engine.inspects[id].Container.Config.Labels["com.docker.compose.config-hash"] = strings.Repeat(
						"d",
						64,
					)
				case "changed mount":
					engine.inspects[id].Container.Mounts[0].Source = "/docker/foreign/data"
				}
				return storage, nil
			}
			result, err := observer.Observe(t.Context(), request)
			if err != nil {
				t.Fatal(err)
			}
			if err := serviceobservation.ValidateResult(request, result); err != nil {
				t.Fatal(err)
			}
			row := result.Observations[0]
			source := row.GetPostgresGeneration().GetReplicationSource()
			if mode == "direct" || mode == "managed primary" || mode == "no healthcheck" {
				if source == nil || hex.EncodeToString(source.ConfigSha256) != config || source.DataDevice != 5 ||
					source.DataInode != 80 ||
					storageReads != 2 ||
					engine.volumeReads != 2 {
					t.Fatalf("the exact PostgreSQL source proof was not reopened: %v", source)
				}
			} else if !row.GetUnavailable() || source != nil {
				t.Fatalf("unsafe PostgreSQL source was certified: %v", source)
			}
		})
	}
}

type replicationSourceReadEngine struct {
	*readEngine
	volume      volume.Volume
	volumeReads int
}

func (engine *replicationSourceReadEngine) VolumeInspect(
	_ context.Context,
	name string,
	_ client.VolumeInspectOptions,
) (client.VolumeInspectResult, error) {
	engine.volumeReads++
	if name != engine.volume.Name {
		return client.VolumeInspectResult{}, nil
	}
	return client.VolumeInspectResult{Volume: engine.volume}, nil
}
