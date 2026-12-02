package hostcommands

import (
	"context"
	"log/slog"
	"os"
	"time"

	"github.com/AlanD20/groundplane/internal/app/remoteagentplatform"
	"github.com/AlanD20/groundplane/internal/common/config"
	upgrade "github.com/AlanD20/groundplane/internal/common/controllerupgrade"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/runner"
	"github.com/AlanD20/groundplane/internal/controller/controllerupgrade"
	"github.com/AlanD20/groundplane/internal/infra/controllerownership"
	"github.com/AlanD20/groundplane/internal/infra/controllerrelease"
	"github.com/AlanD20/groundplane/internal/infra/systemd"
	"github.com/AlanD20/groundplane/pkg/errs"
)

// RunControllerRecovery dispatches the dedicated binary's closed root-only
// bootstrap modes. It does not construct the Controller or its data adapters.
func RunControllerRecovery(ctx context.Context, args []string) error {
	guard := len(args) == 1 && args[0] == upgrade.GuardFlag
	recovering := len(args) == 2 && args[0] == upgrade.RecoveryFlag
	restoring := len(args) == 2 && args[0] == upgrade.MaintenanceRestoreFlag &&
		ids.Validate(ids.KindOperation, args[1]) == nil
	working := len(args) == 2 && args[0] == upgrade.MaintenanceWorkFlag &&
		ids.Validate(ids.KindOperation, args[1]) == nil
	supervising := len(args) == 2 && args[0] == upgrade.MaintenanceRunFlag &&
		ids.Validate(ids.KindOperation, args[1]) == nil
	preparing := len(args) == 5 && args[0] == upgrade.MaintenancePrepareFlag &&
		ids.Validate(ids.KindTask, args[1]) == nil && ids.Validate(ids.KindWorkItem, args[2]) == nil &&
		ids.Validate(ids.KindAttempt, args[3]) == nil && upgrade.Digest(args[4]).Valid()
	settingUp := len(args) == 2 && args[0] == upgrade.RemoteAgentSetupFlag && ids.Validate(ids.KindTask, args[1]) == nil
	if !guard && !recovering && !restoring && !working && !supervising && !preparing && !settingUp {
		return errs.New(errs.KindValidationFailed, "unsupported Controller process arguments")
	}
	if os.Geteuid() != 0 {
		return errs.New(errs.KindStateConflict, "native Controller recovery requires root")
	}
	if settingUp {
		return remoteagentplatform.RunSetupWorker(ctx, args[1])
	}
	store, err := controllerrelease.Open(ctx)
	if err != nil {
		return err
	}
	defer store.Close()
	if guard {
		return store.Guard(ctx, time.Now().UTC())
	}
	if working {
		return runMaintenanceWorker(ctx, store, args[1])
	}
	if preparing {
		return prepareMaintenance(ctx, store, args[1], args[2], args[3], upgrade.Digest(args[4]))
	}
	logger := slog.New(slog.NewTextHandler(os.Stderr, nil))
	control, err := systemd.NewControllerUpgrade(runner.New(logger))
	if err != nil {
		return err
	}
	if restoring || supervising {
		plan, err := store.LoadMaintenancePlan(ctx, args[1])
		if err != nil {
			return err
		}
		supervisor, err := newMaintenanceSupervisor(store, control)
		if err != nil {
			return err
		}
		if supervising {
			manifest, err := store.Inspect(ctx, plan.RepairRelease)
			if err != nil {
				return err
			}
			executing, err := controllerrelease.ExecutingDigest(ctx)
			if err != nil {
				return err
			}
			if manifest.ControllerSHA256 != executing {
				return errs.New(
					errs.KindStateConflict,
					"maintenance supervisor requires the selected repair executable",
				)
			}
			return supervisor.Run(ctx, plan)
		}
		return supervisor.Recover(ctx, plan)
	}
	watchdog, err := controllerupgrade.NewWatchdog(store, control)
	if err != nil {
		return err
	}
	return watchdog.Run(ctx, args[1])
}

func runMaintenanceWorker(ctx context.Context, store *controllerrelease.Store, operationID string) error {
	executing, err := controllerrelease.ExecutingDigest(ctx)
	if err != nil {
		return err
	}
	plan, err := store.AuthorizeMaintenanceWorker(ctx, operationID, executing)
	if err != nil {
		return err
	}
	ctx, cancel := context.WithDeadline(ctx, plan.Deadline)
	defer cancel()
	lease, err := controllerownership.Acquire(ctx)
	if err != nil {
		return err
	}
	defer lease.Close()
	if _, err := store.AuthorizeMaintenanceWorker(ctx, operationID, executing); err != nil {
		return err
	}
	cfg, err := readMaintenanceConfig(ctx)
	if err != nil {
		return err
	}
	return runEnvironmentMaintenance(ctx, plan, cfg, func(ctx context.Context, agent upgrade.MaintenanceAgent) error {
		return store.RecordMaintenanceAgent(ctx, operationID, executing, agent)
	})
}

func readMaintenanceConfig(ctx context.Context) (config.ControllerConfig, error) {
	cfg, document, err := config.LoadControllerDocument(ctx, upgrade.ControllerConfigFile)
	defer clear(document)
	if err != nil {
		return config.ControllerConfig{}, err
	}
	if len(document) == 0 {
		return config.ControllerConfig{}, errs.New(
			errs.KindStateConflict, "maintenance requires the installed Controller configuration",
		)
	}
	return cfg, nil
}
