package taskplanning

import (
	"errors"
	"maps"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/core"
	testentries "github.com/AlanD20/groundplane/internal/infra/etcd/entries"
	"github.com/AlanD20/groundplane/pkg/errs"
)

// Rationale: Blueprint export includes direct Entries, so Apply must adopt
// included direct Entries without losing their value generation and remove
// omitted Entries regardless of which operator surface created them.
func TestReconcileBlueprintEntriesAdoptsDirectAndRemovesOmittedRecords(t *testing.T) {
	now := time.Date(2026, 8, 29, 12, 0, 0, 0, time.UTC)
	environmentID := ids.NewAt(ids.KindEnvironment, now, 1)
	direct, err := testentries.NewRecord(environmentID, core.EnvEntry{
		ID: ids.NewAt(ids.KindEnvEntry, now, 2), Kind: core.EntryKindEnv, Key: "DIRECT",
		Source: core.EntrySource{Kind: core.SourceLiteral, Literal: "kept"}, Exposure: []string{"all"},
	}, ids.NewAt(ids.KindConfig, now, 3))
	if err != nil {
		t.Fatal(err)
	}
	removed, err := testentries.NewBlueprintRecord(environmentID, "old", core.EnvEntry{
		ID: ids.NewAt(ids.KindEnvEntry, now, 4), Kind: core.EntryKindEnv, Key: "old",
		Source: core.EntrySource{Kind: core.SourceLiteral, Literal: "old"}, Exposure: []string{"all"},
	}, ids.NewAt(ids.KindConfig, now, 5))
	if err != nil {
		t.Fatal(err)
	}
	sequence := int64(10)
	allocate := func(kind ids.Kind, _ string) string {
		sequence++
		return ids.NewAt(kind, now, sequence)
	}
	got, err := ReconcileBlueprintEntries(environmentID, map[string]core.EntrySpec{
		"APP_MODE": {
			Kind:     core.EntryKindEnv,
			Source:   core.EntrySourceSpec{Literal: "production"},
			Exposure: []string{"all"},
		},
	}, []testentries.Record{direct, removed}, allocate)
	if err != nil {
		t.Fatal(err)
	}
	if len(got.Current) != 1 || len(got.Values) != 1 || len(got.Removed) != 2 {
		t.Fatalf("reconciliation = %#v", got)
	}
	for _, record := range got.Removed {
		if record.Entry.ID != direct.Entry.ID && record.Entry.ID != removed.Entry.ID {
			t.Fatalf("unexpected removed Entry = %#v", record)
		}
	}
	got, err = ReconcileBlueprintEntries(environmentID, map[string]core.EntrySpec{
		"DIRECT": {
			Kind: core.EntryKindEnv, Source: core.EntrySourceSpec{Literal: "kept"}, Exposure: []string{"all"},
		},
	}, []testentries.Record{direct}, allocate)
	if err != nil || len(got.Current) != 1 || len(got.Values) != 0 || len(got.Removed) != 0 ||
		got.Current[0].Entry.ID != direct.Entry.ID || got.Current[0].CurrentValueGenerationID != direct.CurrentValueGenerationID ||
		got.Current[0].BlueprintKey != "DIRECT" {
		t.Fatalf("direct Entry adoption = %#v, %v", got, err)
	}
	got, err = ReconcileBlueprintEntries(environmentID, map[string]core.EntrySpec{
		"DIRECT": {
			Kind:     core.EntryKindEnv,
			Source:   core.EntrySourceSpec{Literal: "kept"},
			Exposure: []string{"all"},
		},
	}, got.Current, allocate)
	if err != nil || len(got.Values) != 0 || len(got.Removed) != 0 {
		t.Fatalf("unchanged reconciliation = %#v, %v", got, err)
	}
}

// Rationale: a key-only protected literal carries no replacement bytes. Exposure edits may retain
// its exact generation, but changing effective storage would point metadata at a nonexistent key.
func TestReconcileBlueprintEntriesPreservesProtectedLiteralGenerationAndRejectsStorageChange(t *testing.T) {
	now := time.Date(2026, 11, 22, 12, 0, 0, 0, time.UTC)
	environmentID := ids.NewAt(ids.KindEnvironment, now, 1)
	entryID := ids.NewAt(ids.KindEnvEntry, now, 2)
	generationID := ids.NewAt(ids.KindConfig, now, 3)
	current, err := testentries.NewBlueprintRecord(environmentID, "API_TOKEN", core.EnvEntry{
		ID: entryID, Kind: core.EntryKindEnv, Key: "API_TOKEN",
		Source: core.EntrySource{Kind: core.SourceLiteral}, Exposure: []string{"all"}, Encryption: "age",
	}, generationID)
	if err != nil {
		t.Fatal(err)
	}
	allocate := func(kind ids.Kind, _ string) string { return ids.NewAt(kind, now, 10) }

	got, err := ReconcileBlueprintEntries(environmentID, map[string]core.EntrySpec{
		"API_TOKEN": {
			Kind: core.EntryKindEnv, Source: core.EntrySourceSpec{}, Exposure: []string{"api"}, Encryption: "age",
		},
	}, []testentries.Record{current}, allocate)
	if err != nil || len(got.Current) != 1 || len(got.Values) != 0 || len(got.Removed) != 0 ||
		got.Current[0].CurrentValueGenerationID != generationID || got.Current[0].Entry.Encryption != "age" ||
		len(got.Current[0].Entry.Exposure) != 1 || got.Current[0].Entry.Exposure[0] != "api" {
		t.Fatalf("protected literal exposure reconciliation = %#v, %v", got, err)
	}

	_, err = ReconcileBlueprintEntries(environmentID, map[string]core.EntrySpec{
		"API_TOKEN": {
			Kind: core.EntryKindEnv, Source: core.EntrySourceSpec{}, Exposure: []string{"api"}, Encryption: "none",
		},
	}, []testentries.Record{current}, allocate)
	if !errors.Is(err, errs.New(errs.KindValidationFailed, "")) {
		t.Fatalf("protected literal storage change error = %v, want validation failure", err)
	}

	legacy, err := testentries.NewBlueprintRecord(environmentID, "PASSWORD", core.EnvEntry{
		ID: ids.NewAt(ids.KindEnvEntry, now, 4), Kind: core.EntryKindEnv, Key: "PASSWORD",
		Source: core.EntrySource{Kind: core.SourceLiteral}, Exposure: []string{"all"}, Secret: true,
	}, ids.NewAt(ids.KindConfig, now, 5))
	if err != nil {
		t.Fatal(err)
	}
	got, err = ReconcileBlueprintEntries(environmentID, map[string]core.EntrySpec{
		"PASSWORD": {
			Kind: core.EntryKindEnv, Source: core.EntrySourceSpec{}, Exposure: []string{"api"}, Secret: true,
			Encryption: "age",
		},
	}, []testentries.Record{legacy}, allocate)
	if err != nil || len(got.Current) != 1 || len(got.Values) != 0 ||
		got.Current[0].CurrentValueGenerationID != legacy.CurrentValueGenerationID ||
		got.Current[0].Entry.Encryption != "age" {
		t.Fatalf("equivalent explicit storage reconciliation = %#v, %v", got, err)
	}
}

func TestReconcileBlueprintAliasStoresOnlySourceGeneration(t *testing.T) {
	now := time.Date(2026, 12, 20, 12, 0, 0, 0, time.UTC)
	environmentID := ids.NewAt(ids.KindEnvironment, now, 1)
	sequence := int64(1)
	allocate := func(kind ids.Kind, _ string) string {
		sequence++
		return ids.NewAt(kind, now, sequence)
	}
	specs := map[string]core.EntrySpec{
		"ACCOUNT_TOKEN": {
			Kind:       core.EntryKindEnv,
			Exposure:   []string{core.ExposureReferences},
			Secret:     true,
			Encryption: "none",
		},
		"APP_TOKEN": {
			Kind: core.EntryKindEnv, Exposure: []string{"api"},
			Source: core.EntrySourceSpec{EntryRef: "ACCOUNT_TOKEN"},
		},
	}
	created, err := ReconcileBlueprintEntries(environmentID, specs, nil, allocate)
	if err != nil {
		t.Fatal(err)
	}
	if len(created.Current) != 2 || len(created.Values) != 1 || created.Values[0].Record.Entry.Key != "ACCOUNT_TOKEN" {
		t.Fatalf("expected source and alias definitions with exactly one source generation, got %#v", created)
	}
	alias := created.Current[0]
	if alias.Entry.Key == "ACCOUNT_TOKEN" {
		alias = created.Current[1]
	}
	if alias.Entry.Key != "APP_TOKEN" || alias.Entry.Source.EntryRef != "ACCOUNT_TOKEN" ||
		!alias.Entry.Secret || alias.Entry.Encrypted() || alias.CurrentValueGenerationID != "" {
		t.Fatalf("alias did not inherit metadata without cloning the value generation, got %#v", alias)
	}
	reapplied, err := ReconcileBlueprintEntries(environmentID, specs, created.Current, allocate)
	if err != nil || len(reapplied.Values) != 0 || len(reapplied.Removed) != 0 {
		t.Fatalf(
			"exact reapply should preserve both definitions and the selected generation, got %#v, %v",
			reapplied,
			err,
		)
	}
	stronger := maps.Clone(specs)
	stronger["ENCRYPTED_TOKEN"] = core.EntrySpec{
		Kind:     core.EntryKindEnv,
		Exposure: []string{core.ExposureReferences},
		Secret:   true,
	}
	authoredAlias := stronger["APP_TOKEN"]
	authoredAlias.Source.EntryRef = "ENCRYPTED_TOKEN"
	stronger["APP_TOKEN"] = authoredAlias
	retargeted, err := ReconcileBlueprintEntries(environmentID, stronger, reapplied.Current, allocate)
	if err != nil {
		t.Fatal(err)
	}
	if err := ValidateBlueprintEntryAliasChanges(stronger, specs); !errors.Is(
		err,
		errs.New(errs.KindValidationFailed, ""),
	) {
		t.Fatalf("downgrade preview returned %v, want validation failure", err)
	}
	if _, err := ReconcileBlueprintEntries(environmentID, specs, retargeted.Current, allocate); !errors.Is(
		err,
		errs.New(errs.KindValidationFailed, ""),
	) {
		t.Fatalf("downgrade reconciliation returned %v, want validation failure", err)
	}
	delete(specs, "ACCOUNT_TOKEN")
	_, err = ReconcileBlueprintEntries(environmentID, specs, created.Current, allocate)
	if !errors.Is(err, errs.New(errs.KindValidationFailed, "")) {
		t.Fatalf("source omission with a retained alias returned %v, want validation failure", err)
	}
}
