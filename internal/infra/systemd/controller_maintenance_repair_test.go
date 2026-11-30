package systemd

import (
	"context"
	"errors"
	"slices"
	"strings"
	"testing"
	"time"

	upgrade "github.com/AlanD20/groundplane/internal/common/controllerupgrade"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/runner"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
)

func TestMaintenanceRepairLaunchPinsTheArtifactAndRuntime(t *testing.T) {
	fake := runner.NewFake()
	control, err := NewControllerUpgrade(fake)
	if err != nil {
		t.Fatal(err)
	}
	record := systemdRepairRecord()
	if err := control.MaintenanceRepair().Run(t.Context(), record); err != nil {
		t.Fatal(err)
	}
	call := fake.Calls[0]
	executable := upgrade.ReleaseDirectory + "/releases/" + string(record.RepairRelease)[7:] + "/controller"
	if call.Name != "/usr/bin/systemd-run" ||
		!slices.Equal(
			call.Args[len(call.Args)-3:],
			[]string{executable, upgrade.MaintenanceWorkFlag, record.OperationID},
		) ||
		!slices.Contains(call.Args, "--wait") || !slices.Contains(call.Args, "--property=KillMode=control-group") ||
		!slices.Contains(call.Args, "--property=Restart=no") ||
		!slices.ContainsFunc(
			call.Args,
			func(arg string) bool { return strings.HasPrefix(arg, "--property=RuntimeMaxSec=") },
		) ||
		call.Timeout <= 0 || call.Timeout > time.Minute {
		t.Fatalf("repair launch did not pin the worker and manager lifetime: %+v", call)
	}
	record.Phase = upgrade.MaintenanceRestoring
	if err := control.MaintenanceRepair().Run(t.Context(), record); err == nil || len(fake.Calls) != 1 {
		t.Fatal("restoration launched a new repair")
	}
}

func TestMaintenanceRepairStopRequiresObservedProcessExit(t *testing.T) {
	for _, scenario := range []struct {
		name, units, processes string
		allow                  bool
	}{
		{"collected", "", `[]`, true},
		{"inactive", `["UNIT","Repair","loaded","inactive","dead","","/repair",0,"","/"]`, `[]`, true},
		{"cgroup not empty", `["UNIT","Repair","loaded","inactive","dead","","/repair",0,"","/"]`, `[["/repair",42,"process"]]`, false},
		{"pending start", `["UNIT","Repair","loaded","inactive","dead","","/repair",1,"start","/job/1"]`, `[]`, false},
	} {
		t.Run(scenario.name, func(t *testing.T) {
			id := ids.New(ids.KindOperation)
			unit, err := maintenanceRepairUnit(id)
			if err != nil {
				t.Fatal(err)
			}
			fake := runner.NewFake()
			fake.RunFunc = func(_ context.Context, call runner.RunCmdOpts) (runner.Result, error) {
				args := strings.Join(call.Args, " ")
				switch {
				case call.Name == "/usr/bin/systemctl" && args == "stop "+unit:
					return runner.Result{}, errors.New("lost stop reply")
				case strings.HasSuffix(args, "ListUnitsByPatterns asas 0 1 "+unit):
					units := strings.ReplaceAll(scenario.units, "UNIT", unit)
					return runner.Result{Stdout: []byte(`{"type":"a(ssssssouso)","data":[[` + units + `]]}`)}, nil
				case strings.HasSuffix(args, "GetUnitProcesses s "+unit):
					return runner.Result{Stdout: []byte(`{"type":"a(sus)","data":[` + scenario.processes + `]}`)}, nil
				default:
					t.Fatalf("unexpected repair unit command: %q", args)
					return runner.Result{}, nil
				}
			}
			control, err := NewControllerUpgrade(fake)
			if err != nil {
				t.Fatal(err)
			}
			if err := control.MaintenanceRepair().Stop(t.Context(), id); (err == nil) != scenario.allow {
				t.Fatalf("process exit allow=%t, error=%v", scenario.allow, err)
			}
		})
	}
}

func systemdRepairRecord() upgrade.MaintenanceJournal {
	now := time.Now().UTC()
	return upgrade.MaintenanceJournal{
		Schema: 1, OperationID: ids.New(ids.KindOperation), Phase: upgrade.MaintenanceRepairing,
		BootID: "11111111-1111-4111-8111-111111111111", StartedAt: now, Deadline: now.Add(time.Minute),
		Predecessor: upgrade.Hash([]byte("predecessor")), NativeJournal: upgrade.Hash([]byte("native")),
		RepairRelease: upgrade.Hash([]byte("repair")), ReadRevision: 42,
		ExpiredAssignment: workexecution.Attempt{
			ID: ids.New(ids.KindAttempt), TaskID: ids.New(ids.KindTask), WorkItemID: ids.New(ids.KindWorkItem),
			Number: 2, Direction: workexecution.Recovery, AssignedAt: now.Add(-time.Minute), Deadline: now,
			Executor: workexecution.Identity{Executor: workexecution.Agent, HostID: ids.New(ids.KindHost),
				AgentID: ids.New(ids.KindAgent), Generation: 3},
			Input: workexecution.Input{ID: ids.New(ids.KindPlan), SHA256: string(upgrade.Hash([]byte("input")))[7:]},
		},
	}
}
