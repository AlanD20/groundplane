package controllerrelease

import (
	"context"
	"errors"
	"io"
	"io/fs"

	upgrade "github.com/AlanD20/groundplane/internal/common/controllerupgrade"
	"github.com/AlanD20/groundplane/internal/common/ids"
)

// FenceMaintenance publishes the durable marker for the systemd startup
// condition. A caller must still verify the condition and quiesce the native
// writers before arming maintenance on a predecessor that predates this flag.
func (store *Store) FenceMaintenance(ctx context.Context, operationID string) error {
	if ids.Validate(ids.KindOperation, operationID) != nil {
		return phaseConflict()
	}
	unlock, err := store.lock(ctx)
	if err != nil {
		return err
	}
	defer unlock()
	if err := requireNoRemoteAgentSetup(); err != nil {
		return err
	}
	owner, err := store.maintenanceFence(ctx)
	if err != nil {
		return err
	}
	if owner == operationID {
		return syncDirectory(store.root)
	}
	if owner != "" {
		return maintenanceInUse()
	}
	maintenance, found, err := store.Maintenance(ctx)
	if err != nil {
		return err
	}
	if found && maintenance.Phase != upgrade.MaintenanceRestored {
		return maintenanceInUse()
	}
	if found && maintenance.OperationID == operationID {
		return phaseConflict()
	}
	native, found, err := store.Current(ctx)
	if err != nil {
		return err
	}
	if !found || !native.Phase.Settled() {
		return phaseConflict()
	}
	return store.atomicWrite(ctx, store.root, upgrade.MaintenanceFenceLeaf, 0o400, func(output io.Writer) error {
		_, err := io.WriteString(output, operationID)
		return fileError(err)
	})
}

// ReleaseMaintenanceFence is allowed before a journal was armed, or after
// the exact operation restored the predecessor. It cannot release a later
// owner's marker even if the earlier supervisor wakes after a restart.
func (store *Store) ReleaseMaintenanceFence(ctx context.Context, operationID string) error {
	if ids.Validate(ids.KindOperation, operationID) != nil {
		return phaseConflict()
	}
	unlock, err := store.lock(ctx)
	if err != nil {
		return err
	}
	defer unlock()
	owner, err := store.maintenanceFence(ctx)
	if err != nil {
		return err
	}
	if owner != "" && owner != operationID {
		return maintenanceInUse()
	}
	record, found, err := store.Maintenance(ctx)
	if err != nil {
		return err
	}
	if found && record.Phase != upgrade.MaintenanceRestored {
		return maintenanceInUse()
	}
	if owner != "" {
		if err := store.root.Remove(upgrade.MaintenanceFenceLeaf); err != nil {
			return fileError(err)
		}
	}
	return syncDirectory(store.root)
}

func (store *Store) maintenanceFence(ctx context.Context) (string, error) {
	raw, err := store.read(ctx, store.root, upgrade.MaintenanceFenceLeaf, 64)
	if errors.Is(err, fs.ErrNotExist) {
		return "", nil
	}
	if err != nil {
		return "", err
	}
	owner := string(raw)
	if ids.Validate(ids.KindOperation, owner) != nil {
		return "", unsafeFile()
	}
	return owner, nil
}

// MaintenanceFenceOwner lets the independent supervisor resolve an ambiguous
// marker write without removing another operation's fence.
func (store *Store) MaintenanceFenceOwner(ctx context.Context) (string, error) {
	return store.maintenanceFence(ctx)
}

// RecordUnarmedMaintenanceRestoration covers interruption after publishing the
// fence but before the installed Controller could be proven isolated. The
// supervisor can then resume the exact predecessor start even if it crashes
// after releasing the marker. No repair process could have been authorized.
func (store *Store) RecordUnarmedMaintenanceRestoration(
	ctx context.Context,
	expected upgrade.MaintenanceJournal,
) error {
	if expected.Validate() != nil || expected.Phase != upgrade.MaintenanceArmed {
		return phaseConflict()
	}
	unlock, err := store.lock(ctx)
	if err != nil {
		return err
	}
	defer unlock()
	owner, err := store.maintenanceFence(ctx)
	if err != nil {
		return err
	}
	if owner != expected.OperationID {
		return phaseConflict()
	}
	current, found, err := store.Maintenance(ctx)
	if err != nil {
		return err
	}
	if found {
		if current.Phase != upgrade.MaintenanceRestored {
			return maintenanceInUse()
		}
		if current.OperationID == expected.OperationID && !current.SameOperation(expected) {
			return phaseConflict()
		}
	}
	if err := store.requireMaintenancePredecessor(ctx, expected); err != nil {
		return err
	}
	expected.Phase = upgrade.MaintenanceRestored
	return store.writeMaintenance(ctx, expected)
}
