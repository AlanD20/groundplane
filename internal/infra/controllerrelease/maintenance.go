package controllerrelease

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"io/fs"

	upgrade "github.com/AlanD20/groundplane/internal/common/controllerupgrade"
	"github.com/AlanD20/groundplane/internal/common/jcs"
	"github.com/AlanD20/groundplane/pkg/errs"
)

const maintenanceLeaf = "maintenance.json"

func (store *Store) Maintenance(ctx context.Context) (upgrade.MaintenanceJournal, bool, error) {
	raw, err := store.read(ctx, store.root, maintenanceLeaf, maximumJournalBytes)
	if errors.Is(err, fs.ErrNotExist) {
		return upgrade.MaintenanceJournal{}, false, nil
	}
	if err != nil {
		return upgrade.MaintenanceJournal{}, false, err
	}
	record, err := jcs.Decode[upgrade.MaintenanceJournal](raw)
	if err != nil {
		return upgrade.MaintenanceJournal{}, false, err
	}
	if err := record.Validate(); err != nil {
		return upgrade.MaintenanceJournal{}, false, err
	}
	return record, true, nil
}

// ArmMaintenance reserves the local selector without modifying the installed
// executable or native upgrade journal. With a predecessor that cannot read
// this record, the supervisor must already fence new starts and verify that
// both the Controller and any native activation watchdog have exited.
func (store *Store) ArmMaintenance(ctx context.Context, record upgrade.MaintenanceJournal) error {
	if err := record.Validate(); err != nil {
		return err
	}
	if record.Phase != upgrade.MaintenanceArmed {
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
	if !store.liveMaintenance(record) {
		return phaseConflict()
	}
	owner, err := store.maintenanceFence(ctx)
	if err != nil {
		return err
	}
	if owner != record.OperationID {
		return phaseConflict()
	}
	current, found, err := store.Maintenance(ctx)
	if err != nil {
		return err
	}
	if found && current.OperationID == record.OperationID {
		if current.Phase == upgrade.MaintenanceArmed && current.SameOperation(record) {
			return syncDirectory(store.root)
		}
		return phaseConflict()
	}
	if found && current.Phase != upgrade.MaintenanceRestored {
		return maintenanceInUse()
	}
	if err := store.requireMaintenancePredecessor(ctx, record); err != nil {
		return err
	}
	if err := store.requireMaintenanceCandidate(ctx, record); err != nil {
		return err
	}
	if !store.liveMaintenance(record) {
		return phaseConflict()
	}
	return store.writeMaintenance(ctx, record)
}

// VerifyMaintenanceSelection checks the exact predecessor and protocol pairing
// before the foreground supervisor can fence or stop the Controller.
func (store *Store) VerifyMaintenanceSelection(ctx context.Context, record upgrade.MaintenanceJournal) error {
	if record.Validate() != nil || record.Phase != upgrade.MaintenanceArmed {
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
	if err := store.requireMaintenancePredecessor(ctx, record); err != nil {
		return err
	}
	if err := store.requireMaintenanceCandidate(ctx, record); err != nil {
		return err
	}
	if !store.liveMaintenance(record) {
		return phaseConflict()
	}
	return nil
}

func (store *Store) requireMaintenanceCandidate(ctx context.Context, record upgrade.MaintenanceJournal) error {
	selected, found, err := store.Selected(ctx)
	if err != nil {
		return err
	}
	repair, err := store.Inspect(ctx, record.RepairRelease)
	if err != nil {
		return err
	}
	if !found || selected.Manifest.ControllerSHA256 != record.Predecessor ||
		repair.ControllerSHA256 == record.Predecessor ||
		repair.StorageEpoch != selected.Manifest.StorageEpoch ||
		repair.ChannelSchema != selected.Manifest.ChannelSchema || repair.AgentImage != selected.Manifest.AgentImage {
		return phaseConflict()
	}
	return nil
}

// AdvanceMaintenance accepts an exact phase replay, and rejects stale
// supervisors. After timeout or reboot it only permits predecessor restoration.
// The supervisor must supply actual process isolation and restoration evidence
// before publishing the corresponding phases.
func (store *Store) AdvanceMaintenance(ctx context.Context, expected upgrade.MaintenanceJournal,
	next upgrade.MaintenancePhase,
) (upgrade.MaintenanceJournal, error) {
	if expected.Validate() != nil || !expected.Phase.CanAdvance(next) {
		return upgrade.MaintenanceJournal{}, phaseConflict()
	}
	unlock, err := store.lock(ctx)
	if err != nil {
		return upgrade.MaintenanceJournal{}, err
	}
	defer unlock()
	current, found, err := store.Maintenance(ctx)
	if err != nil {
		return upgrade.MaintenanceJournal{}, err
	}
	if !found || !current.SameOperation(expected) {
		return upgrade.MaintenanceJournal{}, phaseConflict()
	}
	advancingRepair := next == upgrade.MaintenanceIsolated || next == upgrade.MaintenanceRepairing
	if advancingRepair && !store.liveMaintenance(current) {
		return upgrade.MaintenanceJournal{}, phaseConflict()
	}
	if advancingRepair {
		if err := store.requireMaintenancePredecessor(ctx, current); err != nil {
			return upgrade.MaintenanceJournal{}, err
		}
	}
	if next == upgrade.MaintenanceRepairing {
		if _, err := store.Inspect(ctx, current.RepairRelease); err != nil {
			return upgrade.MaintenanceJournal{}, err
		}
	}
	if advancingRepair && !store.liveMaintenance(current) {
		return upgrade.MaintenanceJournal{}, phaseConflict()
	}
	if current.Phase != expected.Phase && current.Phase != next {
		return upgrade.MaintenanceJournal{}, phaseConflict()
	}
	if current.Phase != upgrade.MaintenanceRestored {
		owner, err := store.maintenanceFence(ctx)
		if err != nil {
			return upgrade.MaintenanceJournal{}, err
		}
		if owner != current.OperationID {
			return upgrade.MaintenanceJournal{}, phaseConflict()
		}
	}
	if current.Phase == next {
		return current, syncDirectory(store.root)
	}
	if next == upgrade.MaintenanceRestored {
		if err := store.requireMaintenancePredecessor(ctx, current); err != nil {
			return upgrade.MaintenanceJournal{}, err
		}
	}
	current.Phase = next
	if err := store.writeMaintenance(ctx, current); err != nil {
		return upgrade.MaintenanceJournal{}, err
	}
	return current, nil
}

func (store *Store) liveMaintenance(record upgrade.MaintenanceJournal) bool {
	now := store.now()
	return record.BootID == store.bootID && !now.Before(record.StartedAt) && now.Before(record.Deadline)
}

func (store *Store) requireMaintenancePredecessor(ctx context.Context, record upgrade.MaintenanceJournal) error {
	raw, err := store.read(ctx, store.root, "journal.json", maximumJournalBytes)
	if err != nil {
		return err
	}
	native, err := jcs.Decode[upgrade.Journal](raw)
	if err != nil {
		return err
	}
	if err := native.Validate(); err != nil {
		return err
	}
	if !native.Phase.Settled() || upgrade.Hash(raw) != record.NativeJournal {
		return phaseConflict()
	}
	installed, err := store.Installed(ctx)
	if err != nil {
		return err
	}
	if installed != record.Predecessor {
		return phaseConflict()
	}
	return nil
}

// VerifyMaintenancePredecessor checks the original bytes under the same lock
// as native update publication. It grants no permission to start a process.
func (store *Store) VerifyMaintenancePredecessor(ctx context.Context, record upgrade.MaintenanceJournal) error {
	if err := record.Validate(); err != nil {
		return err
	}
	unlock, err := store.lock(ctx)
	if err != nil {
		return err
	}
	defer unlock()
	return store.requireMaintenancePredecessor(ctx, record)
}

func (store *Store) writeMaintenance(ctx context.Context, record upgrade.MaintenanceJournal) error {
	raw, err := json.Marshal(record)
	if err != nil {
		return fileError(err)
	}
	canonical, err := jcs.Canonicalize(raw)
	if err != nil {
		return fileError(err)
	}
	return store.atomicWrite(ctx, store.root, maintenanceLeaf, 0o400, func(output io.Writer) error {
		_, err := output.Write(canonical)
		return fileError(err)
	})
}

func (store *Store) requireNoMaintenance(ctx context.Context) error {
	owner, err := store.maintenanceFence(ctx)
	if err != nil {
		return err
	}
	if owner != "" {
		return maintenanceInUse()
	}
	record, found, err := store.Maintenance(ctx)
	if err != nil {
		return err
	}
	if found && record.Phase != upgrade.MaintenanceRestored {
		return maintenanceInUse()
	}
	return nil
}

func maintenanceInUse() error {
	return errs.New(errs.KindResourceInUse, "Controller maintenance still owns startup")
}
