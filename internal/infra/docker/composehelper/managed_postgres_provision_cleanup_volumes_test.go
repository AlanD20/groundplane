package composehelper

import (
	"context"
	"errors"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingprovision"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/postgres16protocol"
	"github.com/AlanD20/groundplane/internal/common/runner"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

func TestManagedProvisionVolumeCleanupRequiresOwnedUnreferencedVolumes(t *testing.T) {
	from := time.Date(2026, 12, 1, 21, 17, 0, 100000000, time.UTC)
	until := from.Add(3 * time.Second)
	plan := backingprovision.ManagedPostgresProvision{
		EnvironmentID: ids.New(ids.KindEnvironment),
		PrimaryID:     ids.New(ids.KindService),
		DataVolumeID:  ids.New(ids.KindVolume),
	}
	socket := &postgres16protocol.SocketVolume{EnvironmentID: plan.EnvironmentID, ServiceID: plan.PrimaryID}
	directory := "/approved/environment/volume-directory"
	data := &agentpb.ComposeVolume{VolumeId: plan.DataVolumeID, ComposeName: "database",
		DockerName: "gp_vol_" + strings.ToLower(plan.DataVolumeID)}
	spec := managedPostgresDormantSpec{plan: plan, socket: socket, data: data,
		artifact: &agentpb.ComposeArtifact{AuthorizedVolumeDir: directory, ProjectName: socket.ProjectName()}}
	socketName, dataName := socket.DockerName(), data.DockerName
	for _, test := range []struct {
		name        string
		disallowed  bool
		older       bool
		unverified  bool
		wrongSource bool
		inUse       bool
		replaced    bool
		removeFails bool
		wantEffects []string
	}{
		{name: "lost reply reconciles both volumes and exact absence replay", wantEffects: []string{socketName, dataName}},
		{name: "present socket without capture", disallowed: true},
		{name: "old socket outside captured time", older: true},
		{name: "pending socket has no creation evidence", unverified: true},
		{name: "different data bind refuses even socket removal", wrongSource: true},
		{name: "retained data consumer refuses even socket removal", inUse: true},
		{name: "replaced socket between reads", replaced: true},
		{name: "failed absent proof prevents further changes", removeFails: true, wantEffects: []string{socketName}},
	} {
		t.Run(test.name, func(t *testing.T) {
			receipts := make([]backingprovision.ManagedPostgresReceipt, 5)
			receipts[4] = backingprovision.ManagedPostgresReceipt{
				Grant:       backingprovision.ManagedPostgresGrant{AdmittedAt: from},
				Observation: backingprovision.ManagedPostgresObservation{Object: dataName, ObservedAt: until},
			}
			boundary := backingprovision.ManagedPostgresProgress{Receipts: receipts}
			if !test.disallowed {
				boundary.Pending = &backingprovision.ManagedPostgresGrant{
					Stage:      backingprovision.ManagedSocketVolume,
					AdmittedAt: from,
				}
			}
			recovery := backingprovision.ManagedPostgresRecovery{Boundary: boundary,
				Forward: workexecution.Attempt{Deadline: until.Add(time.Second), FinishedAt: &until}}
			socketLabels := socket.Labels()
			socketLabels["com.docker.compose.project"] = socket.ProjectName()
			socketLabels["com.docker.compose.volume"] = postgres16protocol.SocketVolumeComposeName
			socketCreated := from.Truncate(time.Second).Format(time.RFC3339)
			if test.older {
				socketCreated = from.Add(-time.Second).Format(time.RFC3339Nano)
			} else if test.unverified {
				socketCreated = ""
			}
			device := filepath.Join(directory, data.ComposeName)
			if test.wrongSource {
				device += "-different"
			}
			objects := map[string]map[string]any{
				socketName: {
					"Name": socketName, "Driver": "local", "Scope": "local", "Labels": socketLabels,
					"Mountpoint": filepath.Join(
						"/var/lib/docker/volumes",
						socketName,
						"_data",
					), "CreatedAt": socketCreated,
				},
				dataName: {
					"Name": dataName, "Driver": "local", "Scope": "local",
					"Labels": map[string]string{
						"com.docker.compose.project": spec.artifact.ProjectName,
						"com.docker.compose.volume":  data.ComposeName,
					},
					"Options": map[string]string{"type": "none", "o": "bind", "device": device},
					"Mountpoint": filepath.Join(
						"/var/lib/docker/volumes",
						dataName,
						"_data",
					), "CreatedAt": from.Format(time.RFC3339Nano),
				},
			}
			socketReads := 0
			var effects []string
			docker := runner.NewFake()
			docker.RunFunc = func(_ context.Context, cmd runner.RunCmdOpts) (runner.Result, error) {
				last := cmd.Args[len(cmd.Args)-1]
				switch {
				case slices.Equal(cmd.Args[:2], []string{"volume", "ls"}):
					for name := range objects {
						if last == "name=^"+name+"$" {
							return runner.Result{Stdout: []byte(name + "\n")}, nil
						}
					}
				case slices.Equal(cmd.Args[:2], []string{"volume", "inspect"}):
					if last == socketName {
						socketReads++
						if test.replaced && socketReads == 2 {
							objects[socketName]["CreatedAt"] = from.Add(time.Second).Format(time.RFC3339Nano)
						}
					}
					return dormantTestJSON(t, objects[last]), nil
				case slices.Equal(cmd.Args[:2], []string{"container", "ls"}):
					if test.inUse && last == "volume="+dataName {
						return runner.Result{Stdout: []byte(strings.Repeat("a", 64) + "\n")}, nil
					}
				case slices.Equal(cmd.Args, []string{"volume", "rm", "--", socketName}),
					slices.Equal(cmd.Args, []string{"volume", "rm", "--", dataName}):
					effects = append(effects, last)
					if !test.removeFails {
						delete(objects, last)
					}
					return runner.Result{ExitCode: 1}, errors.New("injected lost daemon response")
				default:
					t.Fatalf("unexpected or destructive Docker operation: %v", cmd.Args)
				}
				return runner.Result{}, nil
			}
			err := cleanupManagedProvisionVolumes(
				t.Context(),
				postgresRollbackAgentRunner{Runner: docker},
				spec,
				recovery,
			)
			wantError := test.disallowed || test.older || test.unverified || test.wrongSource || test.inUse ||
				test.replaced ||
				test.removeFails
			if (err != nil) != wantError || !slices.Equal(effects, test.wantEffects) {
				t.Fatalf("unexpected volume retirement: %v %v", effects, err)
			}
			if err == nil {
				if err := cleanupManagedProvisionVolumes(t.Context(), postgresRollbackAgentRunner{Runner: docker}, spec, recovery); err != nil ||
					!slices.Equal(effects, test.wantEffects) {
					t.Fatalf("absence replay issued more commands: %v %v", effects, err)
				}
			}
		})
	}
}
