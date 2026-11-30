package controllerrelease

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"io/fs"

	"golang.org/x/sys/unix"

	upgrade "github.com/AlanD20/groundplane/internal/common/controllerupgrade"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/jcs"
)

// StageMaintenancePlan seals the original supervisor input. The plan cannot
// authorize a repair without the separate owned startup fence and journal.
func (store *Store) StageMaintenancePlan(ctx context.Context, record upgrade.MaintenanceJournal) error {
	if err := record.Validate(); err != nil {
		return err
	}
	if record.Phase != upgrade.MaintenanceArmed {
		return phaseConflict()
	}
	raw, err := json.Marshal(record)
	if err != nil {
		return fileError(err)
	}
	sealed, err := jcs.Canonicalize(raw)
	if err != nil {
		return fileError(err)
	}
	if len(sealed) > maximumJournalBytes {
		return unsafeFile()
	}
	unlock, err := store.lock(ctx)
	if err != nil {
		return err
	}
	defer unlock()
	leaf := maintenancePlanLeaf(record.OperationID)
	current, err := store.read(ctx, store.root, leaf, maximumJournalBytes)
	if errors.Is(err, fs.ErrNotExist) {
		if err := store.publishMaintenanceRecord(ctx, leaf, sealed); err != nil {
			return err
		}
		current, err = store.read(ctx, store.root, leaf, maximumJournalBytes)
	}
	if err != nil {
		return err
	}
	if !bytes.Equal(current, sealed) {
		return phaseConflict()
	}
	// Resync exact replays in case the rename was visible before a failed sync.
	return syncDirectory(store.root)
}

// LoadMaintenancePlan reads only the immutable plan for the exact operation.
// Restoration also needs this record after the original boot or deadline.
func (store *Store) LoadMaintenancePlan(ctx context.Context, operationID string) (upgrade.MaintenanceJournal, error) {
	if ids.Validate(ids.KindOperation, operationID) != nil {
		return upgrade.MaintenanceJournal{}, phaseConflict()
	}
	raw, err := store.read(ctx, store.root, maintenancePlanLeaf(operationID), maximumJournalBytes)
	if err != nil {
		return upgrade.MaintenanceJournal{}, err
	}
	record, err := jcs.Decode[upgrade.MaintenanceJournal](raw)
	if err != nil {
		return upgrade.MaintenanceJournal{}, err
	}
	if err := record.Validate(); err != nil {
		return upgrade.MaintenanceJournal{}, err
	}
	if record.OperationID != operationID || record.Phase != upgrade.MaintenanceArmed {
		return upgrade.MaintenanceJournal{}, phaseConflict()
	}
	return record, nil
}

func maintenancePlanLeaf(operationID string) string {
	return "maintenance-plan-" + operationID + ".json"
}

func (store *Store) publishMaintenanceRecord(ctx context.Context, leaf string, sealed []byte) error {
	staged := "." + leaf + ".staged"
	if err := store.atomicWrite(ctx, store.root, staged, 0o400, func(output io.Writer) error {
		_, err := output.Write(sealed)
		return fileError(err)
	}); err != nil {
		return err
	}
	defer store.root.Remove(staged) // Clean up only this operation's unpublished stage.
	if err := ctx.Err(); err != nil {
		return err
	}
	directory, err := store.root.Open(".")
	if err != nil {
		return fileError(err)
	}
	defer directory.Close()
	fd := int(directory.Fd())
	if err := unix.Renameat2(fd, staged, fd, leaf, unix.RENAME_NOREPLACE); err != nil {
		if !errors.Is(err, fs.ErrExist) {
			return fileError(err)
		}
		return fileError(store.root.Remove(staged))
	}
	return nil
}
