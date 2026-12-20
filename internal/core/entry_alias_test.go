package core

import "testing"

func TestEnvironmentEntryAliases(t *testing.T) {
	source := EnvEntry{
		ID: "owner", Kind: EntryKindEnv, Key: "TOKEN", Secret: true,
		Source: EntrySource{Kind: SourceLiteral}, Exposure: []string{ExposureReferences},
	}
	alias := EnvEntry{
		ID: "alias", Kind: EntryKindEnv, Key: "API_TOKEN",
		Source: EntrySource{Kind: SourceEntryRef, EntryRef: source.Key}, Exposure: []string{"api"},
	}
	entries := []EnvEntry{alias, source}
	if err := ResolveEntryAliases(entries); err != nil {
		t.Fatal(err)
	}
	if !entries[0].Secret || entries[0].EffectiveEncryption() != "age" || len(source.ServiceExposure()) != 0 {
		t.Fatal("resolving a protected references-only source did not preserve its protection and exposure")
	}
	alias = entries[0]
	if err := ValidateEntryAliases(entries); err != nil {
		t.Fatal(err)
	}
	for _, variant := range []struct {
		name   string
		change func(entries []EnvEntry) []EnvEntry
	}{
		{"absent source", func(entries []EnvEntry) []EnvEntry { return entries[:1] }},
		{"ambiguous source key", func(entries []EnvEntry) []EnvEntry { return append(entries, source) }},
		{"alias chain", func(entries []EnvEntry) []EnvEntry {
			entries[1].Source = EntrySource{Kind: SourceEntryRef, EntryRef: alias.Key}
			entries[1].Exposure = []string{"api"}
			return entries
		}},
		{"closed source grant", func(entries []EnvEntry) []EnvEntry {
			entries[1].Exposure = []string{EntryExposureBackupConnector}
			return entries
		}},
		{"mixed references grant", func(entries []EnvEntry) []EnvEntry {
			entries[1].Exposure = []string{ExposureReferences, "api"}
			return entries
		}},
		{"alias references grant", func(entries []EnvEntry) []EnvEntry {
			entries[0].Exposure = []string{ExposureReferences}
			return entries
		}},
		{"narrower source exposure", func(entries []EnvEntry) []EnvEntry {
			entries[1].Exposure = []string{"worker"}
			return entries
		}},
		{"mismatched effective encryption", func(entries []EnvEntry) []EnvEntry {
			entries[1].Encryption = "none"
			return entries
		}},
	} {
		t.Run(variant.name, func(t *testing.T) {
			if err := ValidateEntryAliases(variant.change([]EnvEntry{alias, source})); err == nil {
				t.Fatal("invalid alias set was accepted")
			}
		})
	}
	source.Exposure = []string{"api", "references"}
	if err := ValidateEntryAliases([]EnvEntry{alias, source}); err != nil {
		t.Fatal(err)
	}
	if source.ExposesReferences() || len(source.ServiceExposure()) != 2 {
		t.Fatal("references is a valid Service name")
	}
}
