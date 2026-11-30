package systemd

import (
	"context"
	"strings"
	"testing"

	upgrade "github.com/AlanD20/groundplane/internal/common/controllerupgrade"
	"github.com/AlanD20/groundplane/internal/common/runner"
)

func TestControllerMaintenanceIsolationChecksEffectiveFenceAndWriterState(t *testing.T) {
	condition := `{"type":"a(sbbsi)","data":[["ConditionPathExists",false,true,"` + upgrade.MaintenanceFencePath + `",0]]}`
	controller := `["groundplane-controller.service","Controller","loaded","inactive","dead","","/controller",0,"","/"]`
	failed := strings.Replace(controller, `"inactive","dead"`, `"failed","failed"`, 1)
	watchdog := `["groundplane-controller-upgrade-task_example.service","Watchdog","loaded","active","running","","/watchdog",0,"","/"]`
	emptyProcesses := `{"type":"a(sus)","data":[[]]}`
	for _, scenario := range []struct {
		name, conditions, units, processes string
		allow                              bool
	}{
		{"stopped", condition, controller, emptyProcesses, true},
		{"stopped with a failed exit", condition, failed, emptyProcesses, true},
		{"missing condition", `{"type":"a(sbbsi)","data":[]}`, controller, emptyProcesses, false},
		{"runtime-only condition", condition, controller, emptyProcesses, false},
		{"trigger condition", strings.Replace(condition, "false,true", "true,true", 1), controller, emptyProcesses, false},
		{"non-negated condition", strings.Replace(condition, "false,true", "false,false", 1), controller, emptyProcesses, false},
		{"Controller still running", condition, strings.Replace(controller, "inactive", "active", 1), emptyProcesses, false},
		{"pending start", condition, strings.Replace(controller, `,0,"","/"`, `,2,"start","/job/2"`, 1), emptyProcesses, false},
		{"native watchdog", condition, controller + "," + watchdog, emptyProcesses, false},
		{"remaining cgroup process", condition, controller, `{"type":"a(sus)","data":[[["/group",42,"worker"]]]}`, false},
		{"failed exit with remaining cgroup process", condition, failed, `{"type":"a(sus)","data":[[["/group",42,"worker"]]]}`, false},
		{"incomplete process response", condition, controller, `{"type":"a(sus)","data":[null]}`, false},
	} {
		t.Run(scenario.name, func(t *testing.T) {
			fake := runner.NewFake()
			fake.RunFunc = func(_ context.Context, call runner.RunCmdOpts) (runner.Result, error) {
				if call.Name != "/usr/bin/busctl" || !call.ReplaceEnv || call.CaptureLimitBytes <= 0 {
					t.Fatalf("unbounded or non-systemd command used for isolation proof: %#v", call)
				}
				args := strings.Join(call.Args, " ")
				switch {
				case strings.HasSuffix(args, ".Unit Conditions"):
					return runner.Result{Stdout: []byte(scenario.conditions)}, nil
				case strings.HasSuffix(args, ".Unit DropInPaths"):
					path := upgrade.MaintenanceDropIn
					if scenario.name == "runtime-only condition" {
						path = "/run/systemd/system/groundplane-controller.service.d/fence.conf"
					}
					return runner.Result{Stdout: []byte(`{"type":"as","data":["` + path + `"]}`)}, nil
				case strings.Contains(args, "ListUnitsByPatterns asas 0 2 "+upgrade.ControllerUnit+" "+upgradeWatchdogs):
					return runner.Result{
						Stdout: []byte(`{"type":"a(ssssssouso)","data":[[` + scenario.units + `]]}`),
					}, nil
				case strings.HasSuffix(args, "GetUnitProcesses s "+upgrade.ControllerUnit):
					return runner.Result{Stdout: []byte(scenario.processes)}, nil
				default:
					t.Fatalf("unexpected isolation command: %s", args)
					return runner.Result{}, nil
				}
			}
			control, err := NewControllerUpgrade(fake)
			if err != nil {
				t.Fatal(err)
			}
			if err := control.RequireMaintenanceIsolation(t.Context()); (err == nil) != scenario.allow {
				t.Fatalf("isolation allow=%t, error=%v", scenario.allow, err)
			}
		})
	}
}
