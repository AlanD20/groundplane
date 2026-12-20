// Package previewruntime validates and materializes operator-approved Preview
// Environment configuration. Its outputs belong only to native Release Work.
package previewruntime

import (
	"context"
	"slices"
	"strings"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/taskmaterialization"
	"github.com/AlanD20/groundplane/internal/core"
	"github.com/AlanD20/groundplane/internal/infra/etcd/entries"
	"github.com/AlanD20/groundplane/internal/infra/etcd/entryvalues"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/pkg/errs"
)

const ServiceName = "preview"

type Reader interface {
	GetMany(context.Context, keyvalue.GetManyRequest) (*keyvalue.GetManyResult, error)
}

// ValidateAuthoredEntries rejects reusable Secrets, nonliteral sources, global
// exposure, unapproved variables and any bytes in public desired metadata.
func ValidateAuthoredEntries(values map[string]core.EntrySpec, approved []string) bool {
	if len(values) > len(approved) {
		return false
	}
	for name, entry := range values {
		if !slices.Contains(approved, name) || entry.Kind != core.EntryKindEnv || !entry.Secret ||
			entry.Encryption != "" &&
				entry.Encryption != "age" || len(entry.Exposure) != 1 || entry.Exposure[0] != ServiceName ||
			entry.Path != "" || entry.UID != nil || entry.GID != nil || entry.Source.SecretRef != "" ||
			entry.Source.Fact != nil || entry.Source.Literal != "" || entry.Source.EntryRef != "" {
			return false
		}
	}
	return true
}

// Capture returns only encrypted value references and exact MVCC comparisons.
// Proof includes the stored generation's Environment even for correctly shaped
// references that purport to use an Entry from a different scope.
func Capture(ctx context.Context, reader Reader, environmentID string, revision int64,
	records []entries.Record, approved []string,
) ([]taskmaterialization.GeneratedEnvironmentEntryReference, []keyvalue.Condition, error) {
	if len(records) == 0 {
		return nil, nil, nil
	}
	if reader == nil || revision <= 0 || ids.Validate(ids.KindEnvironment, environmentID) != nil ||
		len(records) > len(approved) {
		return nil, nil, unapprovedEntry()
	}
	keys := make([]string, 0, len(records))
	result := make([]taskmaterialization.GeneratedEnvironmentEntryReference, 0, len(records))
	for _, record := range records {
		entry := record.Entry
		if record.EnvironmentID != environmentID || entries.ValidateRecord(record) != nil ||
			entry.Kind != core.EntryKindEnv || entry.Source.Kind != core.SourceLiteral || entry.Source.Literal != "" ||
			!entry.Secret || !entry.Encrypted() || !slices.Equal(entry.Exposure, []string{ServiceName}) ||
			!slices.Contains(approved, entry.Key) {
			return nil, nil, unapprovedEntry()
		}
		keys = append(keys, entryvalues.SecretKey(entry.ID, record.CurrentValueGenerationID))
		result = append(result, taskmaterialization.GeneratedEnvironmentEntryReference{Name: entry.Key,
			Value: taskmaterialization.EntryValueReference{
				EntryID:           entry.ID,
				ValueGenerationID: record.CurrentValueGenerationID,
				Storage:           taskmaterialization.EntryValueStorageSecret,
			}})
	}
	guards, err := readEncryptedGenerations(ctx, reader, environmentID, revision, result, keys)
	if err != nil {
		return nil, nil, err
	}
	slices.SortFunc(result, func(a, b taskmaterialization.GeneratedEnvironmentEntryReference) int {
		return strings.Compare(a.Name, b.Name)
	})
	for index := 1; index < len(result); index++ {
		if result[index-1].Name == result[index].Name {
			return nil, nil, unapprovedEntry()
		}
	}
	return result, guards, nil
}

func readEncryptedGenerations(ctx context.Context, reader Reader, environmentID string, revision int64,
	values []taskmaterialization.GeneratedEnvironmentEntryReference, keys []string,
) ([]keyvalue.Condition, error) {
	read, err := reader.GetMany(ctx, keyvalue.GetManyRequest{Keys: keys, Revision: revision})
	if err != nil {
		return nil, err
	}
	if read == nil || read.ReadRevision != revision || len(read.Values) != len(keys) {
		return nil, unapprovedEntry()
	}
	defer keyvalue.ClearValues(read.Values)
	guards := make([]keyvalue.Condition, 0, len(keys))
	for i, key := range keys {
		row, expected := read.Values[i], values[i].Value
		if row == nil || row.Key != key || row.ModRevision <= 0 || row.ModRevision > revision {
			return nil, unapprovedEntry()
		}
		generation, err := entryvalues.DecodeSecret(row.Value)
		clear(generation.Ciphertext)
		if err != nil || generation.EnvironmentID != environmentID || generation.EntryID != expected.EntryID ||
			generation.GenerationID != expected.ValueGenerationID {
			return nil, unapprovedEntry()
		}
		guards = append(guards, keyvalue.Condition{Key: key, ModRevision: row.ModRevision})
	}
	return guards, nil
}

func unapprovedEntry() error {
	return errs.New(
		errs.KindRequestForbidden,
		"Preview runtime configuration must use approved encrypted literal Entries exposed only to the Preview Service",
	)
}
