package systemd

import (
	"context"
	"strconv"
	"time"

	upgrade "github.com/AlanD20/groundplane/internal/common/controllerupgrade"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/pkg/errs"
)

// ControllerMaintenanceRepair owns only the operation-named repair unit. The
// independent supervisor can prove it stopped even after losing its own process.
type ControllerMaintenanceRepair struct{ control *ControllerUpgrade }

func (control *ControllerUpgrade) MaintenanceRepair() ControllerMaintenanceRepair {
	return ControllerMaintenanceRepair{control: control}
}

func (repair ControllerMaintenanceRepair) Run(ctx context.Context, record upgrade.MaintenanceJournal) error {
	if err := record.Validate(); err != nil {
		return err
	}
	if record.Phase != upgrade.MaintenanceRepairing {
		return errs.New(errs.KindStateConflict, "Controller repair phase was not authorized")
	}
	unit, err := maintenanceRepairUnit(record.OperationID)
	if err != nil {
		return err
	}
	deadline := record.Deadline
	if caller, ok := ctx.Deadline(); ok && caller.Before(deadline) {
		deadline = caller
	}
	budget := min(time.Until(deadline), upgrade.TaskTimeoutSeconds*time.Second)
	seconds := int64(budget / time.Second)
	if seconds < 1 {
		return context.DeadlineExceeded
	}
	executable := upgrade.ReleaseDirectory + "/releases/" + string(record.RepairRelease)[7:] + "/controller"
	_, err = repair.control.runBounded(ctx, "/usr/bin/systemd-run", []string{
		"--quiet", "--wait", "--collect", "--unit=" + unit, "--expand-environment=no",
		"--property=Type=exec", "--property=Restart=no", "--property=KillMode=control-group",
		"--property=TimeoutStopSec=15s", "--property=RuntimeMaxSec=" + strconv.FormatInt(seconds, 10) + "s",
		"--property=UMask=0077", "--property=NoNewPrivileges=yes",
		executable, upgrade.MaintenanceWorkFlag, record.OperationID,
	}, budget)
	return err
}

func (repair ControllerMaintenanceRepair) Stop(ctx context.Context, operationID string) error {
	unit, err := maintenanceRepairUnit(operationID)
	if err != nil {
		return err
	}
	// systemd may have collected the finished unit, or the stop reply may
	// have been lost. Read back the manager instead of treating either as
	// evidence that the repair process is still live or has stopped.
	_, stopErr := repair.control.run(ctx, "/usr/bin/systemctl", []string{"stop", unit})
	units, err := repair.control.busArray(ctx, "a(ssssssouso)", true, "call", systemdBus, systemdObject,
		systemdBus+".Manager", "ListUnitsByPatterns", "asas", "0", "1", unit)
	if err != nil {
		return err
	}
	if len(units) == 0 {
		return nil
	}
	if len(units) == 1 && stoppedUnit(units[0], unit) {
		processes, err := repair.control.busArray(ctx, "a(sus)", true, "call", systemdBus, systemdObject,
			systemdBus+".Manager", "GetUnitProcesses", "s", unit)
		if err != nil {
			return err
		}
		if len(processes) == 0 {
			return nil
		}
	}
	if stopErr != nil {
		return stopErr
	}
	return errs.New(errs.KindResourceInUse, "Controller maintenance repair still owns its process group")
}

func maintenanceRepairUnit(operationID string) (string, error) {
	if ids.Validate(ids.KindOperation, operationID) != nil {
		return "", errs.New(errs.KindValidationFailed, "Controller maintenance operation is invalid")
	}
	return "groundplane-controller-maintenance-work-" + operationID + ".service", nil
}
