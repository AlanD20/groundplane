package systemd

import (
	"context"
	"encoding/json"
	"slices"

	upgrade "github.com/AlanD20/groundplane/internal/common/controllerupgrade"
	"github.com/AlanD20/groundplane/pkg/errs"
)

const (
	systemdBus       = "org.freedesktop.systemd1"
	systemdObject    = "/org/freedesktop/systemd1"
	controllerObject = systemdObject + "/unit/groundplane_2dcontroller_2eservice"
	upgradeWatchdogs = "groundplane-controller-upgrade-*.service"
)

func (control *ControllerUpgrade) ReloadMaintenanceDropIn(ctx context.Context) error {
	_, err := control.run(ctx, "/usr/bin/systemctl", []string{"daemon-reload"})
	return err
}

// VerifyMaintenanceStartupCondition also works before the Controller stops.
// The supervisor checks this before publishing the durable fence.
func (control *ControllerUpgrade) VerifyMaintenanceStartupCondition(ctx context.Context) error {
	conditions, err := control.busArray(ctx, "a(sbbsi)", false, "get-property", systemdBus, controllerObject,
		systemdBus+".Unit", "Conditions")
	if err != nil {
		return err
	}
	if !hasMaintenanceCondition(conditions) {
		return errs.New(errs.KindStateConflict, "Controller maintenance startup condition is missing from systemd")
	}
	dropIns, err := control.busArray(ctx, "as", false, "get-property", systemdBus, controllerObject,
		systemdBus+".Unit", "DropInPaths")
	if err != nil {
		return err
	}
	if !slices.ContainsFunc(dropIns, func(path json.RawMessage) bool {
		return string(path) == `"`+upgrade.MaintenanceDropIn+`"`
	}) {
		return errs.New(errs.KindStateConflict, "Controller maintenance startup condition is not persistent")
	}
	return nil
}

// RequireMaintenanceIsolation observes the manager's effective condition,
// queued jobs, and Controller cgroup. The caller owns the fence file.
func (control *ControllerUpgrade) RequireMaintenanceIsolation(ctx context.Context) error {
	if err := control.VerifyMaintenanceStartupCondition(ctx); err != nil {
		return err
	}
	units, err := control.busArray(ctx, "a(ssssssouso)", true, "call", systemdBus, systemdObject,
		systemdBus+".Manager", "ListUnitsByPatterns", "asas", "0", "2", upgrade.ControllerUnit, upgradeWatchdogs)
	if err != nil {
		return err
	}
	// Any loaded watchdog prevents isolation. Native watchdogs use --collect
	// and disappear on completion, including failed executions.
	if len(units) != 1 || !stoppedUnit(units[0], upgrade.ControllerUnit) {
		return controllerNotIsolated()
	}
	processes, err := control.busArray(ctx, "a(sus)", true, "call", systemdBus, systemdObject,
		systemdBus+".Manager", "GetUnitProcesses", "s", upgrade.ControllerUnit)
	if err != nil {
		return err
	}
	if len(processes) != 0 {
		return controllerNotIsolated()
	}
	return nil
}

func stoppedUnit(raw json.RawMessage, name string) bool {
	var fields []json.RawMessage
	if json.Unmarshal(raw, &fields) != nil || len(fields) != 10 ||
		string(fields[0]) != `"`+name+`"` || string(fields[2]) != `"loaded"` || string(fields[7]) != "0" {
		return false
	}
	// A predecessor can exit nonzero while draining on SIGTERM. Its failed
	// result is historical. The caller still verifies an empty cgroup.
	active, sub := string(fields[3]), string(fields[4])
	return (active == `"inactive"` && sub == `"dead"`) || (active == `"failed"` && sub == `"failed"`)
}

func hasMaintenanceCondition(conditions []json.RawMessage) bool {
	for _, value := range conditions {
		var fields []json.RawMessage
		if json.Unmarshal(value, &fields) == nil && len(fields) == 5 &&
			string(fields[0]) == `"ConditionPathExists"` && string(fields[1]) == "false" &&
			string(fields[2]) == "true" && string(fields[3]) == `"`+upgrade.MaintenanceFencePath+`"` {
			return true
		}
	}
	return false
}

func (control *ControllerUpgrade) busArray(
	ctx context.Context, signature string, method bool, arguments ...string,
) ([]json.RawMessage, error) {
	result, err := control.run(ctx, "/usr/bin/busctl", append([]string{"--system", "--json=short"}, arguments...))
	if err != nil {
		return nil, err
	}
	var response struct {
		Signature string          `json:"type"`
		Data      json.RawMessage `json:"data"`
	}
	if err := json.Unmarshal(result.Stdout, &response); err != nil || response.Signature != signature {
		return nil, invalidIsolationReply()
	}
	var values []json.RawMessage
	if json.Unmarshal(response.Data, &values) != nil || values == nil {
		return nil, invalidIsolationReply()
	}
	if method {
		// busctl represents a method's array return as its single argument.
		var rows []json.RawMessage
		if len(values) != 1 || json.Unmarshal(values[0], &rows) != nil || rows == nil {
			return nil, invalidIsolationReply()
		}
		return rows, nil
	}
	return values, nil
}

func invalidIsolationReply() error {
	return errs.New(errs.KindStateConflict, "systemd maintenance observation is incomplete")
}

func controllerNotIsolated() error {
	return errs.New(
		errs.KindResourceInUse,
		"Controller maintenance requires an inactive Controller and no update watchdog",
	)
}
