package systemd

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"maps"
	"strconv"
	"strings"

	upgrade "github.com/AlanD20/groundplane/internal/common/controllerupgrade"
	"github.com/AlanD20/groundplane/pkg/errs"
)

func (control *ControllerUpgrade) QueueMaintenanceRestore(ctx context.Context, plan upgrade.MaintenanceJournal) error {
	if err := plan.Validate(); err != nil {
		return err
	}
	name, err := upgrade.MaintenanceRestoreUnitName(plan.OperationID)
	if err != nil {
		return err
	}
	loaded, err := control.showMaintenanceUnit(ctx, name, "LoadState,FragmentPath,DropInPaths,ExecStart")
	if err != nil {
		return err
	}
	command := upgrade.ReleaseDirectory + "/releases/" + string(plan.RepairRelease)[7:] + "/controller"
	expected := "argv[]=" + command + " " + upgrade.MaintenanceRestoreFlag + " " + plan.OperationID + " ;"
	if loaded["LoadState"] != "loaded" || loaded["FragmentPath"] != "/etc/systemd/system/"+name ||
		loaded["DropInPaths"] != "" || strings.Count(loaded["ExecStart"], "argv[]=") != 1 ||
		!strings.Contains(loaded["ExecStart"], expected) {
		return errs.New(errs.KindStateConflict, "systemd did not load the exact maintenance restoration unit")
	}
	// The foreground supervisor holds the host lock. Waiting for the
	// restore process to finish here would deadlock with that lock.
	_, launchErr := control.run(ctx, "/usr/bin/systemctl", []string{"start", "--no-block", name})
	units, err := control.busArray(ctx, "a(ssssssouso)", true, "call", systemdBus, systemdObject,
		systemdBus+".Manager", "ListUnitsByPatterns", "asas", "0", "1", name)
	if err != nil {
		return err
	}
	if len(units) == 1 && restoreQueued(units[0], name) {
		return nil
	}
	if launchErr != nil {
		return launchErr
	}
	return errs.New(errs.KindStateConflict, "systemd did not queue the maintenance restoration unit")
}

func restoreQueued(row json.RawMessage, name string) bool {
	var fields []json.RawMessage
	if json.Unmarshal(row, &fields) != nil || len(fields) != 10 ||
		string(fields[0]) != `"`+name+`"` || string(fields[2]) != `"loaded"` {
		return false
	}
	var job uint64
	return string(fields[3]) == `"activating"` || json.Unmarshal(fields[7], &job) == nil && job > 0
}

func (control *ControllerUpgrade) RequireRunningPredecessor(ctx context.Context, expected upgrade.Digest) error {
	if !expected.Valid() {
		return invalidIsolationReply()
	}
	const fields = "ActiveState,MainPID,InvocationID"
	before, err := control.showMaintenanceUnit(ctx, upgrade.ControllerUnit, fields)
	if err != nil {
		return err
	}
	pid, err := strconv.ParseUint(before["MainPID"], 10, 32)
	invocation, decodeErr := hex.DecodeString(before["InvocationID"])
	if err != nil || pid <= 1 || before["ActiveState"] != "active" ||
		decodeErr != nil || len(invocation) != 16 || before["InvocationID"] == strings.Repeat("0", 32) {
		return predecessorNotRunning()
	}
	executable := "/proc/" + strconv.FormatUint(pid, 10) + "/exe"
	result, err := control.run(ctx, "/usr/bin/sha256sum", []string{"--", executable})
	if err != nil {
		return err
	}
	if strings.TrimSuffix(string(result.Stdout), "\n") != string(expected)[7:]+"  "+executable {
		return predecessorNotRunning()
	}
	after, err := control.showMaintenanceUnit(ctx, upgrade.ControllerUnit, fields)
	if err != nil {
		return err
	}
	if !maps.Equal(before, after) {
		return predecessorNotRunning()
	}
	return nil
}

func (control *ControllerUpgrade) showMaintenanceUnit(
	ctx context.Context, name string, fields string,
) (map[string]string, error) {
	result, err := control.run(ctx, "/usr/bin/systemctl", []string{"show", "--all", "--property=" + fields, name})
	if err != nil {
		return nil, err
	}
	values := make(map[string]string)
	for line := range strings.SplitSeq(strings.TrimSuffix(string(result.Stdout), "\n"), "\n") {
		key, value, found := strings.Cut(line, "=")
		if _, duplicate := values[key]; !found || duplicate {
			return nil, invalidIsolationReply()
		}
		values[key] = value
	}
	for key := range strings.SplitSeq(fields, ",") {
		if _, exists := values[key]; !exists {
			return nil, invalidIsolationReply()
		}
	}
	return values, nil
}

func predecessorNotRunning() error {
	return errs.New(errs.KindStateConflict, "the exact predecessor Controller is not running")
}
