package composehelper

import (
	"context"
	"encoding/json"
	"strings"
	"testing"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/runner"
)

func TestPostgresStandbyAccessRetirementRejectsUnownedDockerMounts(t *testing.T) {
	standby := postgresStandbyCreateFixture(t)
	volume := privatePostgresStandbyAccessVolume(standby)
	const dockerRoot = "/docker"
	mountpoint := dockerRoot + "/volumes/" + volume + "/_data"
	path := standby.Scope.VolumeRoot + "/backing/project/environment/" + volume
	placement := backingchange.PostgresReplicationStandbyPlacement{
		AccessVolume:  volume,
		StandbyConfig: standby.ProtectedAccess,
	}
	input := PostgresReplicationStandbyInterruptionInput{
		Bridge:  PostgresReplicationPrivateBridge{Standby: standby},
		Storage: PostgresReplicationStandbyStorage{AccessStage: PostgresReplicationAccessStaging{Directory: path}},
		Create: backingchange.PostgresReplicationStandbyCreateGrant{
			Revision: 15, Preflight: backingchange.PostgresReplicationStandbyCreatePreflight{
				Placement: placement, SourceReceiptEvidence: standby.ProtectedAccess,
			},
		},
	}
	held := strings.Repeat("c", 64)
	removed := backingchange.PostgresReplicationStandbyRemovalGrant{
		Observation: backingchange.PostgresReplicationStandbyRecoveryObservation{ContainerID: held},
	}
	observer := postgresRollbackObserver{
		AgentID:     "agent",
		ContainerID: strings.Repeat("a", 64),
		Hostname:    "host",
		Image:       "image",
		VolumeRoot:  standby.Scope.VolumeRoot,
	}
	payload := func(rows ...any) runner.Result {
		t.Helper()
		var output strings.Builder
		for _, row := range rows {
			raw, err := json.Marshal(row)
			if err != nil {
				t.Fatal(err)
			}
			output.Write(raw)
			output.WriteByte('\n')
		}
		return runner.Result{Stdout: []byte(output.String())}
	}
	for _, mode := range []string{"exact", "foreign volume", "foreign bind", "held full ID", "changed grant"} {
		t.Run(mode, func(t *testing.T) {
			const foreign = "z-foreign"
			engine := runner.NewFake()
			engine.RunFunc = func(_ context.Context, cmd runner.RunCmdOpts) (runner.Result, error) {
				switch strings.Join(cmd.Args[:2], " ") {
				case "info --format":
					return runner.Result{Stdout: []byte(dockerRoot + "\n")}, nil
				case "volume ls":
					listed := volume + "\n"
					if mode == "foreign volume" {
						listed += foreign + "\n"
					}
					return runner.Result{Stdout: []byte(listed)}, nil
				case "volume inspect":
					labels := postgresReplicationAccessVolumeLabels(standby.Scope.Attempt.ID, input.Create)
					if mode == "changed grant" {
						labels[postgresReplicationAccessGrantLabel] = "16"
					}
					item := map[string]any{
						"Name":       volume,
						"Driver":     "local",
						"Scope":      "local",
						"Mountpoint": mountpoint,
						"Options":    map[string]string{"type": "none", "o": "bind", "device": path},
						"Labels":     labels,
					}
					if mode == "foreign volume" {
						return payload(
							item,
							map[string]any{
								"Name":    foreign,
								"Options": map[string]string{"device": path + "/client.key"},
							},
						), nil
					}
					return payload(item), nil
				case "container ls":
					for _, arg := range cmd.Args {
						if strings.HasPrefix(arg, "id=") || strings.HasPrefix(arg, "name=") {
							if arg == "id="+held && mode == "held full ID" {
								return runner.Result{Stdout: []byte(held + "\n")}, nil
							}
							return runner.Result{}, nil
						}
					}
					listed := observer.ContainerID + "\n"
					if mode == "foreign bind" {
						listed += strings.Repeat("b", 64) + "\n"
					}
					return runner.Result{Stdout: []byte(listed)}, nil
				case "container inspect":
					agent := map[string]any{
						"ID":       observer.ContainerID,
						"Name":     "/groundplane-agent",
						"AgentID":  observer.AgentID,
						"Hostname": observer.Hostname,
						"Image":    observer.Image,
						"Mode":     "host",
						"Kind":     "agent",
						"Managed":  "true",
						"Running":  true,
						"Mounts": []any{
							map[string]any{
								"Type":        "bind",
								"Source":      observer.VolumeRoot,
								"Destination": observer.VolumeRoot,
								"RW":          true,
							},
						},
					}
					if mode == "foreign bind" {
						other := map[string]any{"ID": strings.Repeat("b", 64), "Name": "/foreign",
							"Mounts": []any{
								map[string]any{
									"Type":        "bind",
									"Source":      mountpoint + "/client.key",
									"Destination": "/key",
								},
							}}
						return payload(agent, other), nil
					}
					return payload(agent), nil
				default:
					t.Fatalf("unexpected Docker command %v", cmd.Args)
					return runner.Result{}, nil
				}
			}
			present, err := inspectPostgresStandbyAccessRetirementDocker(t.Context(), engine, input, removed, observer)
			if mode == "exact" && (err != nil || !present) || mode != "exact" && err == nil {
				t.Fatalf("unexpected Docker custody: volume present %v, error %v", present, err)
			}
		})
	}
}
