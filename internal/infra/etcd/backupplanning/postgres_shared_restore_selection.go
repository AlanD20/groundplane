package backupplanning

import (
	"context"
	"slices"
	"strings"
	"unicode/utf8"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/backupruntime"
	"github.com/AlanD20/groundplane/pkg/errs"
)

// PostgresSharedDatabaseRestoreSelection is the exact current database and
// consumer inventory for a logical Point. Its reference seals a preserving
// Restore Database operation and cannot authorize instance replacement.
type PostgresSharedDatabaseRestoreSelection DatabaseReplacementSelection

func (planner *Planner) PreparePostgresSharedDatabaseRestoreSelection(
	ctx context.Context,
	input DatabaseReplacementSelectionInput,
) (
	PostgresSharedDatabaseRestoreSelection, error,
) {
	selected, err := planner.prepareDatabaseRecoverySelection(ctx, input, change.RestoreDatabase)
	if err != nil {
		return PostgresSharedDatabaseRestoreSelection{}, err
	}
	result := PostgresSharedDatabaseRestoreSelection(selected)
	if err := result.validateImpact(); err != nil {
		return PostgresSharedDatabaseRestoreSelection{}, err
	}
	return result, nil
}

func (selected PostgresSharedDatabaseRestoreSelection) Reference(id string) (workexecution.Input, error) {
	if err := selected.validateImpact(); err != nil {
		return workexecution.Input{}, err
	}
	return DatabaseReplacementSelection(selected).recoveryReference(id, change.RestoreDatabase)
}

func (selected PostgresSharedDatabaseRestoreSelection) validateImpact() error {
	if selected.Backing.Adapter != "postgres" || selected.Backing.AdapterVersion != "16" ||
		selected.Inventory.Adapter != selected.Backing.Adapter || selected.Inventory.AdapterVersion != selected.Backing.AdapterVersion ||
		selected.Postgres == nil || selected.Database.Format != backupruntime.BackupRuntimeFormatPostgres ||
		selected.Impact.Operation != change.RestoreDatabase || selected.Impact.SelectedDatabase != selected.Database.Database {
		return invalidPostgresSharedRestoreImpact()
	}
	all := make(map[string]bool, len(selected.Consumers))
	for _, consumer := range selected.Consumers {
		if ids.Validate(ids.KindAttach, consumer.AttachID) != nil || all[consumer.AttachID] {
			return invalidPostgresSharedRestoreImpact()
		}
		all[consumer.AttachID] = true
	}
	covered := make(map[string]bool, len(all))
	previous := ""
	foundTarget := false
	for _, database := range selected.Impact.Databases {
		if database.Database <= previous || len(database.Database) > 63 || !utf8.ValidString(database.Database) ||
			strings.ContainsRune(
				database.Database,
				0,
			) || !database.InCurrentInventory || len(database.ExcludedConsumerAttachIDs) != 0 {
			return invalidPostgresSharedRestoreImpact()
		}
		previous = database.Database
		if database.Database == selected.Database.Database {
			if database.Change != change.RestoreFromPoint ||
				!slices.Contains(database.RetainedConsumerAttachIDs, selected.Database.SourceAttachID) {
				return invalidPostgresSharedRestoreImpact()
			}
			foundTarget = true
		} else if database.Change != change.KeepCurrent {
			return invalidPostgresSharedRestoreImpact()
		}
		previousAttach := ""
		for _, attachID := range database.RetainedConsumerAttachIDs {
			if !all[attachID] || attachID <= previousAttach {
				return invalidPostgresSharedRestoreImpact()
			}
			previousAttach, covered[attachID] = attachID, true
		}
	}
	if !foundTarget || len(covered) != len(all) {
		return invalidPostgresSharedRestoreImpact()
	}
	return nil
}

func invalidPostgresSharedRestoreImpact() error {
	return errs.New(
		errs.KindStateConflict,
		"PostgreSQL database restore requires retaining all other databases and current consumer access",
	)
}
