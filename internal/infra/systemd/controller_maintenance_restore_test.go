package systemd

import (
	"context"
	"errors"
	"strings"
	"testing"

	upgrade "github.com/AlanD20/groundplane/internal/common/controllerupgrade"
	"github.com/AlanD20/groundplane/internal/common/runner"
)

func TestQueueMaintenanceRestoreRequiresExactLoadedUnitAndJob(t *testing.T) {
	plan := systemdRepairRecord()
	plan.Phase = upgrade.MaintenanceArmed
	name, err := upgrade.MaintenanceRestoreUnitName(plan.OperationID)
	if err != nil {
		t.Fatal(err)
	}
	for _, scenario := range []struct {
		name  string
		path  string
		units string
		allow bool
	}{
		{"lost launch response with queued job", "/etc/systemd/system/", `["UNIT","Restore","loaded","inactive","dead","","/restore",42,"start","/jobs/42"]`, true},
		{"foreign fragment", "/run/systemd/system/", "", false},
		{"no restore job", "/etc/systemd/system/", "", false},
	} {
		t.Run(scenario.name, func(t *testing.T) {
			fake := runner.NewFake()
			queued := false
			fake.RunFunc = func(_ context.Context, call runner.RunCmdOpts) (runner.Result, error) {
				command := strings.Join(call.Args, " ")
				switch {
				case strings.HasPrefix(command, "show "):
					executable := upgrade.ReleaseDirectory + "/releases/" + string(plan.RepairRelease)[7:] + "/controller"
					return runner.Result{Stdout: []byte("LoadState=loaded\nFragmentPath=" + scenario.path + name +
						"\nDropInPaths=\nExecStart={ argv[]=" + executable + " --maintenance-restore " +
						plan.OperationID + " ; }\n")}, nil
				case command == "start --no-block "+name:
					queued = true
					return runner.Result{}, errors.New("lost asynchronous launch result")
				case strings.Contains(command, "ListUnitsByPatterns"):
					unit := strings.ReplaceAll(scenario.units, "UNIT", name)
					return runner.Result{Stdout: []byte(`{"type":"a(ssssssouso)","data":[[` + unit + `]]}`)}, nil
				default:
					t.Fatalf("unexpected command %s", command)
					return runner.Result{}, nil
				}
			}
			control, err := NewControllerUpgrade(fake)
			if err != nil {
				t.Fatal(err)
			}
			if err := control.QueueMaintenanceRestore(t.Context(), plan); (err == nil) != scenario.allow ||
				queued && scenario.name == "foreign fragment" {
				t.Fatalf("unexpected restore launch outcome: queued=%t err=%v", queued, err)
			}
		})
	}
}

func TestRunningPredecessorProofRejectsReplacedInvocation(t *testing.T) {
	digest := upgrade.Hash([]byte("predecessor"))
	const invocation = "0123456789abcdef0123456789abcdef"
	for _, scenario := range []string{"stable", "replaced invocation", "wrong executable"} {
		t.Run(scenario, func(t *testing.T) {
			fake := runner.NewFake()
			readbacks := 0
			fake.RunFunc = func(_ context.Context, call runner.RunCmdOpts) (runner.Result, error) {
				switch call.Name {
				case "/usr/bin/systemctl":
					readbacks++
					id := invocation
					if readbacks > 1 && scenario == "replaced invocation" {
						id = strings.Repeat("a", 32)
					}
					return runner.Result{
						Stdout: []byte("ActiveState=active\nMainPID=42\nInvocationID=" + id + "\n"),
					}, nil
				case "/usr/bin/sha256sum":
					reported := digest
					if scenario == "wrong executable" {
						reported = upgrade.Hash([]byte("different controller"))
					}
					return runner.Result{Stdout: []byte(string(reported)[7:] + "  /proc/42/exe\n")}, nil
				default:
					t.Fatalf("unexpected command %s", call.Name)
					return runner.Result{}, nil
				}
			}
			control, err := NewControllerUpgrade(fake)
			if err != nil {
				t.Fatal(err)
			}
			if err = control.RequireRunningPredecessor(t.Context(), digest); (err == nil) != (scenario == "stable") {
				t.Fatalf("unexpected predecessor continuity: %v", err)
			}
		})
	}
}
