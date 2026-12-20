package core

import (
	"fmt"
	"slices"
)

// ExposureReferences grants access to a literal Environment variable through
// aliases. The literal variable itself is excluded from Service injection.
const ExposureReferences = "@references"

// ExposesReferences reports whether this Entry is available only through aliases.
func (entry EnvEntry) ExposesReferences() bool {
	return len(entry.Exposure) == 1 && entry.Exposure[0] == ExposureReferences
}

func validateEntryReferenceExposure(entry EnvEntry) error {
	if slices.Contains(entry.Exposure, ExposureReferences) &&
		(!entry.ExposesReferences() || entry.Kind != EntryKindEnv || entry.Source.Kind != SourceLiteral) {
		return fmt.Errorf(
			"entry %s: %q must be the sole exposure of a literal Environment variable",
			entry.ID,
			ExposureReferences,
		)
	}
	if entry.Source.Kind != SourceEntryRef {
		return nil
	}
	if entry.Kind != EntryKindEnv || entry.Key == "" {
		return fmt.Errorf("entry %s: aliases require an Environment variable destination", entry.ID)
	}
	if len(entry.Exposure) == 0 || slices.Contains(entry.Exposure, "all") && !entry.ExposesAll() {
		return fmt.Errorf("entry %s: aliases require a list of Services or the sole exposure all", entry.ID)
	}
	seen := make(map[string]struct{}, len(entry.Exposure))
	for _, target := range entry.Exposure {
		if target == "" || target == EntryExposureEdgeTunnel || target == EntryExposureBackupConnector {
			return fmt.Errorf("entry %s: aliases can only be exposed to Services", entry.ID)
		}
		if _, duplicate := seen[target]; duplicate {
			return fmt.Errorf("entry %s: alias exposure contains a duplicate Service", entry.ID)
		}
		seen[target] = struct{}{}
	}
	return nil
}

// ValidateEntryAlias checks one alias against a resolved Entry from the same
// Environment, including the inherited protection metadata.
func ValidateEntryAlias(alias, source EnvEntry) error {
	return validateEntryAlias(alias, source, true)
}

func validateEntryAlias(alias, source EnvEntry, requireMatchingProtection bool) error {
	if alias.Source.Kind != SourceEntryRef || alias.Source.EntryRef == "" || alias.Source.EntryRef == alias.Key ||
		source.Key != alias.Source.EntryRef || source.Kind != EntryKindEnv || source.Source.Kind != SourceLiteral {
		return fmt.Errorf(
			"entry %s: source %q must be a different literal variable in this Environment",
			alias.ID,
			alias.Source.EntryRef,
		)
	}
	if err := validateEntryReferenceExposure(alias); err != nil {
		return err
	}
	if err := validateEntryReferenceExposure(source); err != nil {
		return err
	}
	if slices.Contains(source.Exposure, EntryExposureEdgeTunnel) ||
		slices.Contains(source.Exposure, EntryExposureBackupConnector) {
		return fmt.Errorf(
			"entry %s: source %q cannot grant access to a Component or Backup Connector while referenced by this alias",
			alias.ID,
			source.Key,
		)
	}
	if requireMatchingProtection &&
		(alias.Secret != source.Secret || alias.EffectiveEncryption() != source.EffectiveEncryption()) {
		return fmt.Errorf("entry %s: alias secret and encryption must match source %q", alias.ID, source.Key)
	}
	if source.ExposesReferences() || source.ExposesAll() {
		return nil
	}
	if alias.ExposesAll() || slices.Contains(source.Exposure, "all") {
		return fmt.Errorf(
			"entry %s: an all-Services alias requires source %q to have %s or all exposure",
			alias.ID,
			source.Key,
			ExposureReferences,
		)
	}
	for _, target := range alias.Exposure {
		if !slices.Contains(source.Exposure, target) {
			return fmt.Errorf(
				"entry %s: alias exposure exceeds the Service exposure of source %q",
				alias.ID,
				source.Key,
			)
		}
	}
	return nil
}

// ValidateEntryAliases checks the complete Entry set of one Environment.
func ValidateEntryAliases(entries []EnvEntry) error {
	return resolveEntryAliases(entries, false)
}

// ResolveEntryAliases validates a Blueprint's Entry set and fills in the
// protection metadata inherited from each alias's literal source.
func ResolveEntryAliases(entries []EnvEntry) error {
	return resolveEntryAliases(entries, true)
}

func resolveEntryAliases(entries []EnvEntry, inheritProtection bool) error {
	byKey := make(map[string]EnvEntry, len(entries))
	for _, entry := range entries {
		if err := validateEntryReferenceExposure(entry); err != nil {
			return err
		}
		if entry.Kind != EntryKindEnv {
			continue
		}
		if _, duplicate := byKey[entry.Key]; duplicate {
			return fmt.Errorf("entry %s: Environment variable key is duplicated", entry.ID)
		}
		byKey[entry.Key] = entry
	}
	for _, entry := range entries {
		if entry.Source.Kind != SourceEntryRef {
			continue
		}
		if err := validateEntryAlias(entry, byKey[entry.Source.EntryRef], !inheritProtection); err != nil {
			return err
		}
	}
	if inheritProtection {
		for index := range entries {
			entry := &entries[index]
			if entry.Source.Kind == SourceEntryRef {
				source := byKey[entry.Source.EntryRef]
				entry.Secret = source.Secret
				entry.Encryption = source.EffectiveEncryption()
			}
		}
	}
	return nil
}
