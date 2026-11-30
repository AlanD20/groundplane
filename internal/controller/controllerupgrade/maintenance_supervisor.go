package controllerupgrade

import (
	"context"
	"errors"
	"time"

	upgrade "github.com/AlanD20/groundplane/internal/common/controllerupgrade"
	"github.com/AlanD20/groundplane/pkg/errs"
)

type MaintenanceStore interface {
	LockMaintenanceSupervisor(context.Context) (func(), error)
	StageMaintenancePlan(context.Context, upgrade.MaintenanceJournal) error
	InstallMaintenanceRestoreUnit(context.Context, upgrade.MaintenanceJournal) error
	VerifyMaintenanceRestoreUnit(context.Context, upgrade.MaintenanceJournal) error
	DisarmMaintenanceRestoreUnit(context.Context, upgrade.MaintenanceJournal) error
	InstallMaintenanceDropIn(context.Context) error
	MaintenanceFenceOwner(context.Context) (string, error)
	FenceMaintenance(context.Context, string) error
	ReleaseMaintenanceFence(context.Context, string) error
	Maintenance(context.Context) (upgrade.MaintenanceJournal, bool, error)
	ArmMaintenance(context.Context, upgrade.MaintenanceJournal) error
	AdvanceMaintenance(
		context.Context,
		upgrade.MaintenanceJournal,
		upgrade.MaintenancePhase,
	) (upgrade.MaintenanceJournal, error)
	RecordUnarmedMaintenanceRestoration(context.Context, upgrade.MaintenanceJournal) error
	VerifyMaintenanceSelection(context.Context, upgrade.MaintenanceJournal) error
	VerifyMaintenancePredecessor(context.Context, upgrade.MaintenanceJournal) error
}

type MaintenanceUnit interface {
	RecoveryUnit
	VerifyBootstrap(context.Context) error
	ReloadMaintenanceDropIn(context.Context) error
	VerifyMaintenanceStartupCondition(context.Context) error
	RequireMaintenanceIsolation(context.Context) error
	QueueMaintenanceRestore(context.Context, upgrade.MaintenanceJournal) error
	RequireRunningPredecessor(context.Context, upgrade.Digest) error
}

// MaintenanceRepair runs under separate process ownership. Stop must wait for
// the exact repair process and its children to be gone, including after a
// supervisor restart, before the normal Controller may start.
type MaintenanceRepair interface {
	Run(context.Context, upgrade.MaintenanceJournal) error
	Stop(context.Context, string) error
}

type MaintenanceSupervisor struct {
	store  MaintenanceStore
	unit   MaintenanceUnit
	repair MaintenanceRepair
}

func NewMaintenanceSupervisor(
	store MaintenanceStore,
	unit MaintenanceUnit,
	repair MaintenanceRepair,
) (*MaintenanceSupervisor, error) {
	if store == nil || unit == nil || repair == nil {
		return nil, errs.New(errs.KindInternal, "Controller maintenance supervisor dependencies are required")
	}
	return &MaintenanceSupervisor{store: store, unit: unit, repair: repair}, nil
}

// Run attempts maintenance once. A restarted supervisor must use Recover
// with the original sealed plan rather than initiating another repair.
func (supervisor *MaintenanceSupervisor) Run(ctx context.Context, plan upgrade.MaintenanceJournal) error {
	if err := validateMaintenancePlan(plan); err != nil {
		return err
	}
	run, cancel := context.WithDeadline(ctx, plan.Deadline)
	defer cancel()
	unlock, err := supervisor.store.LockMaintenanceSupervisor(run)
	if err != nil {
		return err
	}
	defer unlock()
	owner, err := supervisor.store.MaintenanceFenceOwner(run)
	if err != nil {
		return err
	}
	current, found, err := supervisor.store.Maintenance(run)
	if err != nil {
		return err
	}
	if owner != "" ||
		found && (current.OperationID == plan.OperationID || current.Phase != upgrade.MaintenanceRestored) {
		return errs.New(errs.KindResourceInUse, "Controller maintenance already has durable state; resume restoration")
	}
	for _, step := range []func(context.Context) error{
		func(ctx context.Context) error { return supervisor.store.VerifyMaintenanceSelection(ctx, plan) },
		supervisor.unit.VerifyBootstrap,
		func(ctx context.Context) error { return supervisor.store.StageMaintenancePlan(ctx, plan) },
		func(ctx context.Context) error { return supervisor.store.InstallMaintenanceRestoreUnit(ctx, plan) },
		supervisor.store.InstallMaintenanceDropIn,
		supervisor.unit.ReloadMaintenanceDropIn,
		supervisor.unit.VerifyMaintenanceStartupCondition,
		func(ctx context.Context) error { return supervisor.store.VerifyMaintenanceRestoreUnit(ctx, plan) },
		func(ctx context.Context) error { return supervisor.unit.QueueMaintenanceRestore(ctx, plan) },
	} {
		if err := step(run); err != nil {
			return err
		}
	}
	repairErr := supervisor.runFenced(run, plan)
	restore, stop := context.WithTimeout(context.WithoutCancel(ctx), upgrade.RecoveryReserveSeconds*time.Second)
	defer stop()
	return errors.Join(repairErr, supervisor.restore(restore, plan))
}

func (supervisor *MaintenanceSupervisor) runFenced(ctx context.Context, plan upgrade.MaintenanceJournal) error {
	if err := supervisor.store.FenceMaintenance(ctx, plan.OperationID); err != nil {
		return err
	}
	if err := supervisor.unit.Stop(ctx); err != nil {
		return err
	}
	if err := supervisor.unit.RequireMaintenanceIsolation(ctx); err != nil {
		return err
	}
	if err := supervisor.store.ArmMaintenance(ctx, plan); err != nil {
		return err
	}
	isolated, err := supervisor.store.AdvanceMaintenance(ctx, plan, upgrade.MaintenanceIsolated)
	if err != nil {
		return err
	}
	repairing, err := supervisor.store.AdvanceMaintenance(ctx, isolated, upgrade.MaintenanceRepairing)
	if err != nil {
		return err
	}
	return supervisor.repair.Run(ctx, repairing)
}

// Recover restores the predecessor without invoking the repair again. It is
// safe to run after reboot, an interrupted fence write or a lost Start reply.
func (supervisor *MaintenanceSupervisor) Recover(ctx context.Context, plan upgrade.MaintenanceJournal) error {
	if err := validateMaintenancePlan(plan); err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(ctx, upgrade.RecoveryReserveSeconds*time.Second)
	defer cancel()
	unlock, err := supervisor.store.LockMaintenanceSupervisor(ctx)
	if err != nil {
		return err
	}
	defer unlock()
	if err := supervisor.restore(ctx, plan); err != nil {
		return err
	}
	return supervisor.store.DisarmMaintenanceRestoreUnit(ctx, plan)
}

func (supervisor *MaintenanceSupervisor) restore(ctx context.Context, plan upgrade.MaintenanceJournal) error {
	owner, err := supervisor.store.MaintenanceFenceOwner(ctx)
	if err != nil {
		return err
	}
	if owner != "" && owner != plan.OperationID {
		return errs.New(errs.KindResourceInUse, "another Controller maintenance operation owns startup")
	}
	current, found, err := supervisor.store.Maintenance(ctx)
	if err != nil {
		return err
	}
	if found && current.OperationID == plan.OperationID {
		if !current.SameOperation(plan) || owner == "" && current.Phase != upgrade.MaintenanceRestored {
			return errs.New(
				errs.KindStateConflict,
				"Controller maintenance restoration differs from its persisted plan",
			)
		}
		if err := supervisor.restoreArmed(ctx, current); err != nil {
			return err
		}
	} else {
		if owner == "" {
			return nil
		}
		if err := supervisor.store.RecordUnarmedMaintenanceRestoration(ctx, plan); err != nil {
			return err
		}
	}
	if err := supervisor.store.VerifyMaintenancePredecessor(ctx, plan); err != nil {
		return err
	}
	if err := supervisor.unit.VerifyBootstrap(ctx); err != nil {
		return err
	}
	if err := supervisor.store.ReleaseMaintenanceFence(ctx, plan.OperationID); err != nil {
		return err
	}
	if err := supervisor.unit.Start(ctx); err != nil {
		return err
	}
	return supervisor.unit.RequireRunningPredecessor(ctx, plan.Predecessor)
}

func (supervisor *MaintenanceSupervisor) restoreArmed(ctx context.Context, current upgrade.MaintenanceJournal) error {
	if current.Phase == upgrade.MaintenanceRestored {
		return nil
	}
	if current.Phase != upgrade.MaintenanceRestoring {
		restoring, err := supervisor.store.AdvanceMaintenance(ctx, current, upgrade.MaintenanceRestoring)
		if err != nil {
			return err
		}
		current = restoring
	}
	if err := supervisor.repair.Stop(ctx, current.OperationID); err != nil {
		return err
	}
	_, err := supervisor.store.AdvanceMaintenance(ctx, current, upgrade.MaintenanceRestored)
	return err
}

func validateMaintenancePlan(plan upgrade.MaintenanceJournal) error {
	if err := plan.Validate(); err != nil {
		return err
	}
	if plan.Phase != upgrade.MaintenanceArmed {
		return errs.New(errs.KindValidationFailed, "Controller maintenance requires the original plan")
	}
	return nil
}
