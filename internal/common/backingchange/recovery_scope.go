package backingchange

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"slices"
	"strings"
	"unicode/utf8"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/jcs"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/pkg/errs"
)

type RecoveryInventoryKind string

const (
	DatabaseRecoveryInventory RecoveryInventoryKind = "database"
	InstanceRecoveryInventory RecoveryInventoryKind = "instance"
)

// CurrentRecoveryDatabase comes from the current managed database inventory
// and its authorized Attach access. Attach IDs identify a grant to this
// particular database, including access shared with other consumers.
type CurrentRecoveryDatabase struct {
	Name              string
	ConsumerAttachIDs []string
}

// RecoveryInventory is taken from the verified point. An empty inventory is
// valid for a verified instance that captured no user databases.
type RecoveryInventory struct {
	Kind      RecoveryInventoryKind
	Databases []string
}

type RecoveryScopeInput struct {
	Operation        Operation
	SelectedDatabase string
	Current          []CurrentRecoveryDatabase
	Archive          RecoveryInventory
}

type RecoveryDataChange string

const (
	KeepCurrent      RecoveryDataChange = "keep_current"
	RestoreFromPoint RecoveryDataChange = "restore_from_point"
	Remove           RecoveryDataChange = "remove"
)

type RecoveryDatabaseImpact struct {
	Database                  string             `json:"database"`
	Change                    RecoveryDataChange `json:"change"`
	InCurrentInventory        bool               `json:"in_current_inventory"`
	RetainedConsumerAttachIDs []string           `json:"retained_consumer_attach_ids,omitempty"`
	ExcludedConsumerAttachIDs []string           `json:"excluded_consumer_attach_ids,omitempty"`
}

// RecoveryScope is the canonical operator preview and the input to the plan's
// consumer digest. Rows and Attach IDs are sorted by their exact identities.
type RecoveryScope struct {
	Operation        Operation                `json:"operation"`
	SelectedDatabase string                   `json:"selected_database,omitempty"`
	Databases        []RecoveryDatabaseImpact `json:"databases"`
}

// ReviewRecoveryScope calculates the data and connection effects of one exact
// reviewed operation. The caller owns verifying the captured inventories and
// resolving cross-database dependencies before choosing a cutover mode.
func ReviewRecoveryScope(input RecoveryScopeInput) (RecoveryScope, error) {
	current := make(map[string][]string, len(input.Current))
	for _, database := range input.Current {
		if _, duplicate := current[database.Name]; duplicate || !validRecoveryDatabaseName(database.Name) {
			return RecoveryScope{}, errs.New(
				errs.KindValidationFailed,
				"current database inventory is invalid or duplicated",
			)
		}
		consumers := slices.Clone(database.ConsumerAttachIDs)
		for _, attachID := range consumers {
			if ids.Validate(ids.KindAttach, attachID) != nil {
				return RecoveryScope{}, errs.New(
					errs.KindValidationFailed,
					"current database consumer requires an exact Attach ID",
				)
			}
		}
		slices.Sort(consumers)
		current[database.Name] = slices.Compact(consumers)
	}
	restored, err := selectedRecoveryDatabases(input, current)
	if err != nil {
		return RecoveryScope{}, err
	}

	keepUnrestored := input.Operation == RestoreDatabase || input.Operation == ChangeRuntime
	rows := make([]RecoveryDatabaseImpact, 0, len(current)+len(restored))
	for database, consumers := range current {
		row := RecoveryDatabaseImpact{Database: database, InCurrentInventory: true}
		if _, restore := restored[database]; restore {
			row.Change, row.RetainedConsumerAttachIDs = RestoreFromPoint, consumers
			delete(restored, database)
		} else if keepUnrestored {
			row.Change, row.RetainedConsumerAttachIDs = KeepCurrent, consumers
		} else {
			row.Change, row.ExcludedConsumerAttachIDs = Remove, consumers
		}
		rows = append(rows, row)
	}
	for database := range restored {
		rows = append(rows, RecoveryDatabaseImpact{Database: database, Change: RestoreFromPoint})
	}
	slices.SortFunc(rows, func(left, right RecoveryDatabaseImpact) int {
		return strings.Compare(left.Database, right.Database)
	})
	return RecoveryScope{Operation: input.Operation, SelectedDatabase: input.SelectedDatabase, Databases: rows}, nil
}

func selectedRecoveryDatabases(input RecoveryScopeInput, current map[string][]string) (map[string]struct{}, error) {
	switch input.Operation {
	case RestoreDatabase, ReplaceWithDatabase:
		if !validRecoveryDatabaseName(input.SelectedDatabase) || input.Archive.Kind != DatabaseRecoveryInventory ||
			len(input.Archive.Databases) != 1 || input.Archive.Databases[0] != input.SelectedDatabase {
			return nil, errs.New(
				errs.KindValidationFailed,
				"database restore requires the exact selected database recovery point",
			)
		}
		if _, exists := current[input.SelectedDatabase]; !exists && input.Operation == RestoreDatabase {
			return nil, errs.New(
				errs.KindStateConflict,
				"selected restore database is absent from the current inventory",
			)
		}
		return map[string]struct{}{input.SelectedDatabase: {}}, nil
	case RestoreInstance:
		if input.SelectedDatabase != "" || input.Archive.Kind != InstanceRecoveryInventory {
			return nil, errs.New(errs.KindValidationFailed, "instance restore requires a whole-instance recovery point")
		}
		restored := make(map[string]struct{}, len(input.Archive.Databases))
		for _, database := range input.Archive.Databases {
			if _, duplicate := restored[database]; duplicate || !validRecoveryDatabaseName(database) {
				return nil, errs.New(
					errs.KindValidationFailed,
					"recovery point database inventory is invalid or duplicated",
				)
			}
			restored[database] = struct{}{}
		}
		return restored, nil
	case ChangeRuntime:
		if input.SelectedDatabase != "" || input.Archive.Kind != "" || len(input.Archive.Databases) != 0 {
			return nil, errs.New(
				errs.KindValidationFailed,
				"runtime change preserves current data and accepts no recovery inventory",
			)
		}
		return nil, nil
	default:
		return nil, errs.New(errs.KindValidationFailed, "database change operation is invalid")
	}
}

func validRecoveryDatabaseName(name string) bool {
	return name != "" && len(name) <= 256 && utf8.ValidString(name) && !strings.ContainsRune(name, 0)
}

// Reference pins the projection from ReviewRecoveryScope for Plan.Consumers.
// Apply recomputes the projection against authoritative captured inputs.
func (scope RecoveryScope) Reference(id string) (workexecution.Input, error) {
	if ids.Validate(ids.KindPlan, id) != nil || scope.Databases == nil {
		return workexecution.Input{}, errs.New(
			errs.KindValidationFailed,
			"reviewed database scope requires a captured plan identity",
		)
	}
	encoded, err := json.Marshal(scope)
	if err != nil {
		return workexecution.Input{}, errs.Wrap(errs.KindInternal, err)
	}
	canonical, err := jcs.Canonicalize(encoded)
	if err != nil {
		return workexecution.Input{}, err
	}
	digest := sha256.Sum256(canonical)
	return workexecution.Input{ID: id, SHA256: hex.EncodeToString(digest[:])}, nil
}
