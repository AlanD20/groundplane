package entry

import (
	entryrecord "github.com/AlanD20/groundplane/internal/infra/etcd/entries"
	etcdstore "github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"sort"

	"github.com/AlanD20/groundplane/internal/core"

	"github.com/AlanD20/groundplane/pkg/errs"
)

// BlueprintProjection validates pinned Entry metadata without losing authored
// keys. Reconciliation and explicit Script grants consume this same projection.
func BlueprintProjection(
	current []etcdstore.Versioned[entryrecord.Record],
) ([]entryrecord.Record, error) {
	records := make([]entryrecord.Record, len(current))
	for index, versioned := range current {
		var err error
		records[index], err = entryrecord.NewRecord(
			versioned.Record.EnvironmentID,
			versioned.Record.Entry,
			versioned.Record.CurrentValueGenerationID,
		)
		if err != nil {
			return nil, err
		}
		records[index].BlueprintKey = versioned.Record.BlueprintKey
	}
	sort.Slice(records, func(left int, right int) bool {
		return records[left].Entry.ID < records[right].Entry.ID
	})
	return records, nil
}

// BlueprintAuthoring includes every operator-managed Environment Entry. Direct
// Entries use their destination as the initial authored key; Apply can then
// claim that key without changing their stable id or selected value generation.
// Private Entry generation bytes are never read here.
func BlueprintAuthoring(
	records []entryrecord.Record,
) (map[string]core.EntrySpec, error) {
	result := make(map[string]core.EntrySpec)
	for _, record := range records {
		key := BlueprintKey(record)
		if key == "" {
			return nil, errs.New(errs.KindInternal, "Environment Entry has no Blueprint identity")
		}
		if _, duplicate := result[key]; duplicate {
			return nil, errs.New(errs.KindInternal, "Environment Blueprint Entry key is duplicated")
		}
		entry := record.Entry
		source := core.EntrySourceSpec{
			Literal:   entry.Source.Literal,
			SecretRef: entry.Source.SecretRef,
			EntryRef:  entry.Source.EntryRef,
			Fact:      entry.Source.Fact,
		}
		spec := core.EntrySpec{
			Kind: entry.Kind, Path: entry.Path, UID: entry.UID, GID: entry.GID,
			Source: source, Exposure: append([]string(nil), entry.Exposure...),
		}
		if entry.Source.Kind != core.SourceEntryRef {
			spec.Secret, spec.Encryption = entry.Secret, entry.Encryption
		}
		result[key] = spec
	}
	return result, nil
}

// BlueprintKey returns the stable authored key used to adopt a direct Entry.
func BlueprintKey(record entryrecord.Record) string {
	return entryrecord.BlueprintIdentityKey(record)
}
