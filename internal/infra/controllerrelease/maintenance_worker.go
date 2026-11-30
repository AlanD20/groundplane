package controllerrelease

import (
	"context"

	upgrade "github.com/AlanD20/groundplane/internal/common/controllerupgrade"
	"github.com/AlanD20/groundplane/internal/common/ids"
)

// AuthorizeMaintenanceWorker verifies the private worker against the live
// repair selection. The caller supplies the digest of its running executable.
func (store *Store) AuthorizeMaintenanceWorker(
	ctx context.Context, operationID string, executing upgrade.Digest,
) (upgrade.MaintenanceJournal, error) {
	if ids.Validate(ids.KindOperation, operationID) != nil || !executing.Valid() {
		return upgrade.MaintenanceJournal{}, phaseConflict()
	}
	unlock, err := store.lock(ctx)
	if err != nil {
		return upgrade.MaintenanceJournal{}, err
	}
	defer unlock()
	return store.authorizeMaintenanceWorkerLocked(ctx, operationID, executing)
}

func (store *Store) authorizeMaintenanceWorkerLocked(
	ctx context.Context, operationID string, executing upgrade.Digest,
) (upgrade.MaintenanceJournal, error) {
	plan, err := store.LoadMaintenancePlan(ctx, operationID)
	if err != nil {
		return upgrade.MaintenanceJournal{}, err
	}
	current, found, err := store.Maintenance(ctx)
	if err != nil {
		return upgrade.MaintenanceJournal{}, err
	}
	if !found || current.Phase != upgrade.MaintenanceRepairing || !current.SameOperation(plan) ||
		!store.liveMaintenance(current) {
		return upgrade.MaintenanceJournal{}, phaseConflict()
	}
	owner, err := store.maintenanceFence(ctx)
	if err != nil {
		return upgrade.MaintenanceJournal{}, err
	}
	if owner != operationID {
		return upgrade.MaintenanceJournal{}, phaseConflict()
	}
	if err := store.requireMaintenancePredecessor(ctx, current); err != nil {
		return upgrade.MaintenanceJournal{}, err
	}
	manifest, err := store.Inspect(ctx, current.RepairRelease)
	if err != nil {
		return upgrade.MaintenanceJournal{}, err
	}
	if manifest.ControllerSHA256 != executing || !store.liveMaintenance(current) {
		return upgrade.MaintenanceJournal{}, phaseConflict()
	}
	return current, nil
}
