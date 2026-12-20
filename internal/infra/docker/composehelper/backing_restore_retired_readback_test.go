package composehelper

import (
	"context"
	"encoding/json"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/environmentpath"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/runner"
	"github.com/AlanD20/groundplane/internal/infra/docker/backingfence"
)

func TestPostgresRetiredCleanupRechecksFenceAndStorageAfterCensus(t *testing.T) {
	for _, variant := range []string{"exact", "missing retired", "changed fence", "substituted inode", "active changed", "shared data"} {
		t.Run(variant, func(t *testing.T) {
			input := postgresRetiredReadbackFixture()
			if variant == "shared data" {
				input.ActiveData = input.RetiredData
			}
			census := false
			observed, err := checkPostgresRetiredCleanup(t.Context(), input,
				func(_ context.Context, target backingchange.FenceTarget) (backingfence.Observation, error) {
					if target == input.Retired {
						result := input.Fence
						if variant == "missing retired" {
							return backingfence.Observation{
								ContainerID: target.ContainerID,
								Status:      backingfence.Absent,
							}, nil
						}
						if census && variant == "changed fence" {
							result.FinishedAt = result.FinishedAt.Add(time.Second)
						}
						return result, nil
					}
					result := backingfence.Observation{
						ContainerID: target.ContainerID,
						StartedAt:   target.StartedAt,
						Status:      backingfence.Running,
					}
					if census && variant == "active changed" {
						result.StartedAt = result.StartedAt.Add(time.Second)
					}
					return result, nil
				}, func(_ context.Context, target backingchange.FenceTarget) (backingchange.PostgresStorageIdentity, error) {
					if target == input.Retired {
						result := input.RetiredData
						if census && variant == "substituted inode" {
							result.Inode++
						}
						return result, nil
					}
					return input.ActiveData, nil
				}, func(context.Context) error {
					census = true
					return nil
				})
			if variant != "exact" {
				if err == nil || observed != (PostgresRetiredCleanupReadback{}) {
					t.Fatalf("unsafe observation accepted: %+v, %v", observed, err)
				}
				return
			}
			if err != nil || !census || observed.Retired != input.Fence || observed.RetiredData != input.RetiredData ||
				observed.Active.ContainerID != input.Active.ContainerID || observed.ActiveData != input.ActiveData || observed.ObservedAt.IsZero() {
				t.Fatalf("exact pair did not produce bounded readback: %+v, %v", observed, err)
			}
		})
	}
}

func TestPostgresRetiredCleanupRejectsForeignDockerReferences(t *testing.T) {
	input := postgresRetiredReadbackFixture()
	retired := input.Retired
	selected := filepath.Join(
		input.VolumeRoot,
		"platform",
		retired.ProjectID,
		retired.EnvironmentID,
		retired.DataVolumeKey,
	)
	volumeName := "gp_vol_" + strings.ToLower(retired.DataVolumeID)
	const mountpoint = "/var/lib/docker/volumes/retired/_data"
	targetVolume := dormantRetirementVolume{
		Scope:      "local",
		Mountpoint: mountpoint,
		managedVolumeInspection: managedVolumeInspection{
			Name: volumeName, Driver: "local", Options: map[string]string{"type": "none", "o": "bind", "device": selected},
			Labels: map[string]string{"com.docker.compose.project": "gp-" + strings.ToLower(retired.EnvironmentID),
				"com.docker.compose.volume": retired.DataVolumeKey, "com.groundplane.managed": "true", "com.groundplane.kind": "volume",
				"com.groundplane.project-id": retired.ProjectID, "com.groundplane.environment-id": retired.EnvironmentID}},
	}
	for _, variant := range []string{"exact observer", "other bind", "volume alias", "foreign observer"} {
		t.Run(variant, func(t *testing.T) {
			observerID := strings.Repeat("d", 64)
			observer := postgresRollbackObserver{AgentID: input.AgentID, ContainerID: observerID,
				Hostname: observerID[:12], Image: "agent", VolumeRoot: input.VolumeRoot}
			member := postgresRollbackTopologyMember{
				ID:       observerID,
				Name:     "/groundplane-agent",
				AgentID:  observer.AgentID,
				Hostname: observer.Hostname,
				Image:    observer.Image,
				Mode:     "host",
				Kind:     "agent",
				Managed:  "true",
				Running:  true,
			}
			bytes, err := json.Marshal(
				map[string]any{"Mounts": []map[string]any{{"Type": "bind", "Source": input.VolumeRoot,
					"Destination": input.VolumeRoot, "RW": true}}},
			)
			if err != nil || json.Unmarshal(bytes, &member) != nil {
				t.Fatal("encode observer mount fixture")
			}
			if variant == "foreign observer" {
				member.AgentID = "other"
			}
			volumes := []dormantRetirementVolume{targetVolume}
			if variant == "volume alias" {
				volumes = append(volumes, dormantRetirementVolume{Scope: "local", Mountpoint: "/docker/alias",
					managedVolumeInspection: managedVolumeInspection{
						Name:    "foreign",
						Options: map[string]string{"device": selected + "/child"},
					}})
			}
			containers := []postgresRollbackTopologyMember{
				{ID: retired.ContainerID},
				member,
				{ID: input.Active.ContainerID, Running: true},
			}
			if variant == "other bind" {
				if err := json.Unmarshal([]byte(`{"Mounts":[{"Type":"bind","Source":"`+mountpoint+`/pg_wal","Destination":"/data"}]}`), &containers[2]); err != nil {
					t.Fatal(err)
				}
			}
			docker := runner.NewFake()
			docker.RunFunc = func(_ context.Context, command runner.RunCmdOpts) (runner.Result, error) {
				var lines []string
				switch strings.Join(command.Args[:2], " ") {
				case "volume ls":
					for _, volume := range volumes {
						lines = append(lines, volume.Name)
					}
				case "volume inspect":
					for _, volume := range volumes {
						lines = append(lines, postgresRetiredReadbackJSON(t, volume))
					}
				case "container ls":
					for _, container := range containers {
						lines = append(lines, container.ID)
					}
				case "container inspect":
					for _, container := range containers {
						lines = append(lines, postgresRetiredReadbackJSON(t, container))
					}
				default:
					t.Fatalf("unexpected Docker command: %v", command.Args)
				}
				return runner.Result{Stdout: []byte(strings.Join(lines, "\n"))}, nil
			}
			err = inspectPostgresRetiredDockerReferences(t.Context(), docker, input, observer)
			if (err == nil) != (variant == "exact observer") {
				t.Fatalf("unexpected retained-reference census result: %v", err)
			}
		})
	}
}

func postgresRetiredReadbackJSON(t *testing.T, value any) string {
	t.Helper()
	bytes, err := json.Marshal(value)
	if err != nil {
		t.Fatal(err)
	}
	return string(bytes)
}

func postgresRetiredReadbackFixture() PostgresRetiredCleanupInput {
	at := time.Date(2026, 12, 6, 17, 0, 0, 0, time.UTC)
	retired := backingchange.FenceTarget{Engine: backingchange.Postgres, ContainerID: strings.Repeat("a", 64),
		ImageID: "sha256:" + strings.Repeat("c", 64), StartedAt: at,
		ProjectID: ids.New(
			ids.KindProject,
		), EnvironmentID: ids.New(ids.KindEnvironment), ServiceID: ids.New(ids.KindService),
		AppliedPlanID: ids.New(
			ids.KindPlan,
		), RenderGeneration: 1, ComposeName: "postgres", DataVolumeID: ids.New(ids.KindVolume), DataVolumeKey: "retired"}
	active := retired
	active.ContainerID, active.DataVolumeID, active.DataVolumeKey = strings.Repeat(
		"b",
		64,
	), ids.New(
		ids.KindVolume,
	), "active"
	active.StartedAt = at.Add(2 * time.Minute)
	return PostgresRetiredCleanupInput{AgentID: ids.New(ids.KindAgent), VolumeRoot: environmentpath.DefaultVolumeRoot,
		Retired: retired, Active: active, RetiredData: backingchange.PostgresStorageIdentity{Device: 1, Inode: 2},
		ActiveData: backingchange.PostgresStorageIdentity{Device: 1, Inode: 3}, Fence: backingfence.Observation{
			ContainerID: retired.ContainerID, Status: backingfence.Exited, RestartDisabled: true, StartedAt: at, FinishedAt: at.Add(time.Minute)}}
}
