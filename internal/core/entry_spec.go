package core

import (
	"fmt"
	"sort"
)

const maximumAuthoredEntryValueBytes = 256 << 10

// ProjectEntrySpec converts one authored x-gp-entry map member into the
// unified desired Entry model. logicalKey is identity input; for env Entries
// it is also the runtime variable name.
func ProjectEntrySpec(logicalKey string, spec EntrySpec, entryID string) (EnvEntry, error) {
	if logicalKey == "" {
		return EnvEntry{}, fmt.Errorf("entry: logical key is required")
	}
	sourceKinds := 0
	source := EntrySource{Kind: SourceLiteral, Literal: spec.Source.Literal}
	if spec.Source.Literal != "" {
		sourceKinds++
	}
	if spec.Source.SecretRef != "" {
		sourceKinds++
		source = EntrySource{Kind: SourceSecretRef, SecretRef: spec.Source.SecretRef}
	}
	if spec.Source.Fact != nil {
		sourceKinds++
		fact := *spec.Source.Fact
		source = EntrySource{Kind: SourceFact, Fact: &fact}
	}
	if spec.Source.EntryRef != "" {
		sourceKinds++
		source = EntrySource{Kind: SourceEntryRef, EntryRef: spec.Source.EntryRef}
	}
	if sourceKinds > 1 {
		return EnvEntry{}, fmt.Errorf("entry %s: source kinds are mutually exclusive", logicalKey)
	}
	if source.Kind == SourceEntryRef && (spec.Secret || spec.Encryption != "") {
		return EnvEntry{}, fmt.Errorf("entry %s: aliases inherit secret and encryption from their source", logicalKey)
	}
	if len(spec.Source.Literal) > maximumAuthoredEntryValueBytes {
		return EnvEntry{}, fmt.Errorf("entry %s: literal exceeds 256 KiB", logicalKey)
	}
	exposure := append([]string(nil), spec.Exposure...)
	sort.Strings(exposure)
	for index, value := range exposure {
		if value == "" || index > 0 && value == exposure[index-1] {
			return EnvEntry{}, fmt.Errorf("entry %s: exposure is empty or duplicated", logicalKey)
		}
		if value == "all" && len(exposure) != 1 {
			return EnvEntry{}, fmt.Errorf("entry %s: exposure all must be the only value", logicalKey)
		}
	}
	entry := EnvEntry{
		ID: entryID, Kind: spec.Kind, Path: spec.Path, UID: spec.UID, GID: spec.GID,
		Source: source, Exposure: exposure, Secret: spec.Secret, Encryption: spec.Encryption,
	}
	if entry.Kind == EntryKindEnv {
		entry.Key = logicalKey
	}
	validation := entry
	if validation.ValueMetadataProtected() && validation.Source.Kind == SourceLiteral {
		validation.Source.Literal = ""
	}
	if err := validation.Validate(); err != nil {
		return EnvEntry{}, err
	}
	return entry, nil
}

func (e EnvEntry) Validate() error {
	if e.ID == "" {
		return fmt.Errorf("entry: id is required")
	}
	if e.Encryption != "" && e.Encryption != "age" && e.Encryption != "none" {
		return fmt.Errorf("entry %s: encryption must be %q or %q", e.ID, "age", "none")
	}
	switch e.Kind {
	case EntryKindEnv:
		if e.Key == "" {
			return fmt.Errorf("entry %s: kind=env requires key", e.ID)
		}
		if e.Path != "" {
			return fmt.Errorf("entry %s: kind=env must not set path", e.ID)
		}
		if e.UID != nil || e.GID != nil {
			return fmt.Errorf("entry %s: kind=env must not set uid or gid", e.ID)
		}
	case EntryKindFile:
		if e.Path == "" {
			return fmt.Errorf("entry %s: kind=file requires path", e.ID)
		}
		if e.Key != "" {
			return fmt.Errorf("entry %s: kind=file must not set key", e.ID)
		}
		if e.UID == nil || e.GID == nil {
			return fmt.Errorf("entry %s: kind=file requires explicit uid and gid", e.ID)
		}
	default:
		return fmt.Errorf("entry %s: kind must be %q or %q", e.ID, EntryKindEnv, EntryKindFile)
	}

	switch e.Source.Kind {
	case SourceLiteral:
		if e.Source.SecretRef != "" || e.Source.Fact != nil || e.Source.EntryRef != "" {
			return fmt.Errorf("entry %s: literal source carries another source kind", e.ID)
		}
	case SourceSecretRef:
		if e.Source.SecretRef == "" || e.Source.Literal != "" || e.Source.Fact != nil || e.Source.EntryRef != "" {
			return fmt.Errorf("entry %s: source.kind=%q requires secret_ref", e.ID, SourceSecretRef)
		}
	case SourceFact:
		if e.Source.Fact == nil || e.Source.Literal != "" || e.Source.SecretRef != "" || e.Source.EntryRef != "" {
			return fmt.Errorf("entry %s: source.kind=%q requires fact", e.ID, SourceFact)
		}
		if e.Source.Fact.Attach == "" || e.Source.Fact.Key == "" {
			return fmt.Errorf("entry %s: fact source requires attach and key", e.ID)
		}
	case SourceEntryRef:
		if e.Source.EntryRef == "" || e.Source.Literal != "" || e.Source.SecretRef != "" || e.Source.Fact != nil {
			return fmt.Errorf(
				"entry %s: source.kind=%q requires the entry_ref source field alone",
				e.ID,
				SourceEntryRef,
			)
		}
	default:
		return fmt.Errorf(
			"entry %s: source.kind must be %q, %q, %q, or %q",
			e.ID,
			SourceLiteral,
			SourceSecretRef,
			SourceFact,
			SourceEntryRef,
		)
	}

	if len(e.Exposure) == 0 {
		return fmt.Errorf(
			"entry %s: exposure must list at least one Service, %q, or a closed consumer grant",
			e.ID,
			"all",
		)
	}
	if err := validateEntryReferenceExposure(e); err != nil {
		return err
	}
	for _, target := range e.Exposure {
		if target == EntryExposureBackupConnector &&
			(!e.ExposesBackupConnector() || !e.ValueMetadataProtected() || e.Source.Kind != SourceLiteral) {
			return fmt.Errorf(
				"entry %s: Backup Connector credential must be an exclusively exposed protected literal",
				e.ID,
			)
		}
		if target == EntryExposureEdgeTunnel &&
			(len(e.Exposure) != 1 || e.Kind != EntryKindEnv || !e.Secret || e.Source.Kind != SourceLiteral) {
			return fmt.Errorf(
				"entry %s: Component token must be an exclusively exposed protected Environment variable",
				e.ID,
			)
		}
	}
	if e.ValueMetadataProtected() && e.Source.Kind == SourceLiteral && e.Source.Literal != "" {
		return fmt.Errorf("entry %s: protected entries must not carry a plaintext literal value", e.ID)
	}
	return nil
}
