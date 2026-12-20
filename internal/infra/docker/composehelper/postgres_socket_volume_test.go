package composehelper

import (
	"context"
	"encoding/json"
	"testing"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/postgres16protocol"
	"github.com/AlanD20/groundplane/internal/common/runner"
	"github.com/AlanD20/groundplane/pkg/errs"
)

// BAK-22: startup must refuse a foreign Docker volume. Only initial backing
// provisioning creates a missing socket and confirms its resulting ownership.
func TestEnsurePostgresSocketVolumeRequiresCorrectOwner(t *testing.T) {
	for _, scenario := range []struct {
		name        string
		state       string
		allowCreate bool
		wantCreate  bool
		wantErr     bool
		raceCreate  bool
	}{
		{name: "first provision", state: "missing", allowCreate: true, wantCreate: true},
		{name: "existing patch", state: "owned"},
		{name: "missing socket on patch", state: "missing", wantErr: true},
		{name: "foreign volume on first provision", state: "foreign", allowCreate: true, wantErr: true},
		{name: "foreign volume appeared during create", state: "missing", allowCreate: true, wantCreate: true, wantErr: true, raceCreate: true},
	} {
		t.Run(scenario.name, func(t *testing.T) {
			state, created := scenario.state, false
			socket := postgres16protocol.SocketVolume{
				EnvironmentID: ids.New(ids.KindEnvironment),
				ServiceID:     ids.New(ids.KindService),
			}
			commands := runner.NewFake()
			commands.RunFunc = func(_ context.Context, options runner.RunCmdOpts) (runner.Result, error) {
				switch options.Args[1] {
				case "create":
					created, state = true, "owned"
					if scenario.raceCreate {
						state = "foreign"
					}
					return runner.Result{}, nil
				case "inspect":
					if state == "missing" {
						return runner.Result{
								ExitCode: 1,
							}, errs.New(
								errs.KindRequestFailed,
								"Docker reported a missing volume",
							)
					}
					observed := postgresSocketInspection{
						Name:   socket.DockerName(),
						Driver: "local",
						Scope:  "local",
						Labels: socket.Labels(),
					}
					observed.Labels["com.docker.compose.project"] = socket.ProjectName()
					observed.Labels["com.docker.compose.volume"] = postgres16protocol.SocketVolumeComposeName
					if state == "foreign" {
						observed.Labels["com.groundplane.service-id"] = ids.New(ids.KindService)
					}
					value, err := json.Marshal(observed)
					if err != nil {
						t.Fatal(err)
					}
					return runner.Result{Stdout: value}, nil
				default:
					t.Fatalf("unexpected command %v", options.Args)
					return runner.Result{}, nil
				}
			}
			err := ensurePostgresSocketVolume(t.Context(), commands, &socket, scenario.allowCreate)
			if created != scenario.wantCreate || (err != nil) != scenario.wantErr {
				t.Fatalf("created=%v err=%v", created, err)
			}
		})
	}
}
