package operations

import (
	"github.com/AlanD20/groundplane/internal/core"
	entryrecord "github.com/AlanD20/groundplane/internal/infra/etcd/entries"
	"github.com/AlanD20/groundplane/pkg/errs"
)

func inheritEntryAliasProtection(desired core.EnvEntry, encryption string, previous *entryrecord.Record,
	current []entryrecord.Record,
) (core.EnvEntry, error) {
	for _, record := range current {
		source := record.Entry
		if source.Kind != core.EntryKindEnv || source.Key != desired.Source.EntryRef {
			continue
		}
		if source.Source.Kind != core.SourceLiteral || source.ID == desired.ID {
			break
		}
		if (previous != nil || desired.Secret) && desired.Secret != source.Secret {
			return core.EnvEntry{}, errs.New(
				errs.KindValidationFailed,
				"Entry alias must use its source's confidentiality class",
			)
		}
		if encryption != "" && encryption != source.EffectiveEncryption() {
			return core.EnvEntry{}, errs.New(errs.KindValidationFailed, "Entry alias must use its source's encryption")
		}
		desired.Secret, desired.Encryption = source.Secret, source.EffectiveEncryption()
		return desired, nil
	}
	return core.EnvEntry{}, errs.Newf(errs.KindValidationFailed,
		"Entry alias source %q must be a different literal variable in this Environment", desired.Source.EntryRef)
}

func validateEntryMutationAliases(records []entryrecord.Record, previous, next *entryrecord.Record) error {
	if next == nil && previous != nil && previous.Entry.Kind == core.EntryKindEnv {
		for _, record := range records {
			if record.Entry.Source.Kind == core.SourceEntryRef && record.Entry.Source.EntryRef == previous.Entry.Key {
				return errs.Newf(errs.KindResourceInUse,
					"Entry %q is the source of alias %q. Update or remove the alias first",
					previous.Entry.Key, record.Entry.Key)
			}
		}
	}
	return entryrecord.ValidateAliases(records)
}
