package entries

import (
	"github.com/AlanD20/groundplane/internal/core"
	"github.com/AlanD20/groundplane/pkg/errs"
)

// ValidateAliases checks the complete Entry set of one Environment.
func ValidateAliases(records []Record) error {
	values := make([]core.EnvEntry, len(records))
	for index, record := range records {
		if record.EnvironmentID != records[0].EnvironmentID {
			return errs.New(errs.KindValidationFailed, "Entry alias validation requires a single Environment")
		}
		values[index] = record.Entry
	}
	if err := core.ValidateEntryAliases(values); err != nil {
		return errs.New(errs.KindValidationFailed, err.Error())
	}
	return nil
}
