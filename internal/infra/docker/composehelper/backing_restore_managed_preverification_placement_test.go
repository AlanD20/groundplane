package composehelper

import (
	"context"
	"encoding/json"
	"errors"
	"reflect"
	"slices"
	"testing"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/postgres16protocol"
	"github.com/AlanD20/groundplane/internal/common/runner"
)

func TestManagedPreverificationPlacementRetirementResumesExactResources(t *testing.T) {
	data := managedProvisionCleanupVolumeObservation{CreatedAt: "data", Mountpoint: "/managed/data"}
	socket := managedProvisionCleanupVolumeObservation{CreatedAt: "socket", Mountpoint: "/managed/socket"}
	for _, tt := range []struct {
		name       string
		state      managedPreverificationPlacement
		want       []string
		substitute bool
		conflict   bool
	}{
		{name: "grant without Docker effects", state: managedPreverificationPlacement{directory: true}},
		{name: "partially placed socket", state: managedPreverificationPlacement{socket: socket, directory: true},
			want: []string{"volume/socket"}},
		{name: "partially placed volumes", state: managedPreverificationPlacement{data: data, socket: socket, directory: true},
			want: []string{"volume/data", "volume/socket"}},
		{name: "complete stopped placement with lost remove reply",
			state: managedPreverificationPlacement{container: "candidate", data: data, socket: socket, directory: true},
			want:  []string{"container/candidate", "volume/data", "volume/socket"}},
		{name: "remaining object changed during removal",
			state: managedPreverificationPlacement{container: "candidate", data: data, socket: socket, directory: true},
			want:  []string{"container/candidate"}, substitute: true, conflict: true},
		{name: "replacement reopens settled storage"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			observed := tt.state
			var commands []string
			err := retireManagedPreverificationObjects(
				tt.state,
				"data",
				"socket",
				func() (managedPreverificationPlacement, error) {
					return observed, nil
				},
				func(kind, name string) error {
					commands = append(commands, kind+"/"+name)
					switch name {
					case "candidate":
						observed.container = ""
						if tt.substitute {
							observed.data.CreatedAt = "different"
						}
						return errors.New("lost removal reply")
					case "data":
						observed.data = managedProvisionCleanupVolumeObservation{}
					case "socket":
						observed.socket = managedProvisionCleanupVolumeObservation{}
					default:
						t.Fatalf("unexpected object removal %s", name)
					}
					return nil
				},
			)
			if (err != nil) != tt.conflict || !reflect.DeepEqual(commands, tt.want) ||
				observed.directory != tt.state.directory {
				t.Fatalf("retirement effects %v, remaining %+v, error %v", commands, observed, err)
			}
		})
	}
}

func TestManagedPreverificationPlacementRejectsIdleSocketAlias(t *testing.T) {
	socket := &postgres16protocol.SocketVolume{
		EnvironmentID: ids.New(ids.KindEnvironment),
		ServiceID:     ids.New(ids.KindService),
	}
	socketName := socket.DockerName()
	mount := "/var/lib/docker/volumes/" + socketName + "/_data"
	labels := socket.Labels()
	labels["com.docker.compose.project"] = socket.ProjectName()
	labels["com.docker.compose.volume"] = postgres16protocol.SocketVolumeComposeName
	spec := dormantPostgresSpec{socket: socket}
	for _, alias := range []string{"", mount + "/private", "/var/lib/docker/volumes/" + socketName} {
		records := []map[string]any{
			{"Name": socketName, "Mountpoint": mount, "Driver": "local", "Scope": "local", "Labels": labels},
		}
		names := socketName + "\n"
		if alias != "" {
			records = append(records, map[string]any{"Name": "foreign", "Options": map[string]string{"device": alias}})
			names += "foreign\n"
		}
		var output []byte
		for _, record := range records {
			line, err := json.Marshal(record)
			if err != nil {
				t.Fatal(err)
			}
			output = append(append(output, line...), '\n')
		}
		docker := runner.NewFake()
		docker.RunFunc = func(_ context.Context, call runner.RunCmdOpts) (runner.Result, error) {
			switch {
			case slices.Equal(call.Args, []string{"volume", "ls", "--quiet"}):
				return runner.Result{Stdout: []byte(names)}, nil
			case slices.Equal(call.Args[:2], []string{"volume", "inspect"}):
				return runner.Result{Stdout: output}, nil
			default:
				t.Fatalf("unexpected Docker operation %v", call.Args)
				return runner.Result{}, nil
			}
		}
		_, err := readDormantRetirementVolumesWithSocket(
			t.Context(),
			postgresRollbackAgentRunner{Runner: docker},
			spec,
			"/data",
			mount,
		)
		if (err != nil) != (alias != "") {
			t.Fatalf("alias %q returned %v", alias, err)
		}
	}
}
