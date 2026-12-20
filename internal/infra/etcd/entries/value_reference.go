package entries

import (
	"github.com/AlanD20/groundplane/internal/core"
	"github.com/AlanD20/groundplane/pkg/errs"
)

type valueRecordKey struct {
	environmentID string
	key           string
}

// ValueRecords indexes the value owners in a single captured projection.
type ValueRecords struct {
	byKey map[valueRecordKey]Record
}

func IndexValueRecords(records []Record) ValueRecords {
	index := ValueRecords{byKey: make(map[valueRecordKey]Record, len(records))}
	for _, record := range records {
		if record.Entry.Kind != core.EntryKindEnv {
			continue
		}
		key := valueRecordKey{environmentID: record.EnvironmentID, key: record.Entry.Key}
		if _, duplicate := index.byKey[key]; duplicate {
			index.byKey[key] = Record{}
			continue
		}
		index.byKey[key] = record
	}
	return index
}

// Resolve returns the record that owns the selected immutable value. An alias
// follows a literal in the captured projection without consulting current state.
func (index ValueRecords) Resolve(record Record) (Record, error) {
	if record.Entry.Source.Kind != core.SourceEntryRef {
		return record, nil
	}
	key := valueRecordKey{environmentID: record.EnvironmentID, key: record.Entry.Source.EntryRef}
	source := index.byKey[key]
	if ValidateRecord(record) != nil || ValidateRecord(source) != nil {
		return Record{}, errs.New(errs.KindValidationFailed, "Environment Entry alias source is unavailable")
	}
	if err := core.ValidateEntryAlias(record.Entry, source.Entry); err != nil {
		return Record{}, errs.Wrap(errs.KindValidationFailed, err)
	}
	return source, nil
}
