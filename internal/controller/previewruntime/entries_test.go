package previewruntime

import (
	"bytes"
	"context"
	"crypto/sha256"
	"fmt"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/entrymaterialization"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/taskmaterialization"
	"github.com/AlanD20/groundplane/internal/controller/environmentfile"
	"github.com/AlanD20/groundplane/internal/core"
	"github.com/AlanD20/groundplane/internal/infra/etcd/entries"
	"github.com/AlanD20/groundplane/internal/infra/etcd/entryvalues"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
)

type generationReader struct {
	key, environmentID    string
	entryID, generationID string
}

func (reader generationReader) GetMany(
	_ context.Context,
	req keyvalue.GetManyRequest,
) (*keyvalue.GetManyResult, error) {
	if req.Revision != 9 || len(req.Keys) != 1 || req.Keys[0] != reader.key {
		return nil, fmt.Errorf("unexpected encrypted generation read: %v", req)
	}
	ciphertext := []byte("sealed fixture")
	value, err := entryvalues.EncodeSecret(entryvalues.SecretGeneration{
		EnvironmentID: reader.environmentID, EntryID: reader.entryID, GenerationID: reader.generationID,
		CreatedAt: time.Now().UTC(), EnvelopeVersion: 1, Cipher: "age-x25519", DigestAlgorithm: "sha256",
		CiphertextSHA256: fmt.Sprintf("%x", sha256.Sum256(ciphertext)), Ciphertext: ciphertext,
	})
	if err != nil {
		return nil, err
	}
	return &keyvalue.GetManyResult{ReadRevision: req.Revision,
			Values: []*keyvalue.KeyValue{{Key: reader.key, Value: bytes.Clone(value), ModRevision: 8}}},
		nil
}

func TestCaptureUsesOnlyApprovedEncryptedEnvironmentValues(t *testing.T) {
	environmentID, entryID, generationID := ids.New(
		ids.KindEnvironment,
	), ids.New(
		ids.KindEnvEntry,
	), ids.New(
		ids.KindConfig,
	)
	record, err := entries.NewRecord(environmentID, core.EnvEntry{
		ID: entryID, Kind: core.EntryKindEnv, Key: "RUNTIME_TOKEN",
		Source: core.EntrySource{
			Kind: core.SourceLiteral,
		}, Secret: true, Encryption: "age", Exposure: []string{ServiceName},
	}, generationID)
	if err != nil {
		t.Fatal(err)
	}
	reader := generationReader{environmentID: environmentID, entryID: entryID, generationID: generationID,
		key: entryvalues.SecretKey(entryID, generationID)}
	approved := []string{"RUNTIME_TOKEN"}
	refs, guards, err := Capture(t.Context(), reader, environmentID, 9, []entries.Record{record}, approved)
	if err != nil || len(refs) != 1 || len(guards) != 1 ||
		guards[0] != (keyvalue.Condition{Key: reader.key, ModRevision: 8}) ||
		refs[0].Secret != nil ||
		refs[0].Name != "RUNTIME_TOKEN" ||
		refs[0].Value != (taskmaterialization.EntryValueReference{EntryID: entryID, ValueGenerationID: generationID, Storage: taskmaterialization.EntryValueStorageSecret}) {
		t.Fatalf("capture = (%v, %v, %v)", refs, guards, err)
	}
	for _, tc := range []struct {
		name   string
		change func(*entries.Record, *generationReader)
	}{
		{"unreviewed name", func(record *entries.Record, _ *generationReader) { record.Entry.Key = "OTHER" }},
		{"plaintext storage", func(record *entries.Record, _ *generationReader) { record.Entry.Encryption = "none" }},
		{"plaintext metadata", func(record *entries.Record, _ *generationReader) { record.Entry.Source.Literal = "unsealed" }},
		{"environment-wide exposure", func(record *entries.Record, _ *generationReader) { record.Entry.Exposure = []string{"all"} }},
		{"foreign service exposure", func(record *entries.Record, _ *generationReader) {
			record.Entry.Exposure = []string{ServiceName, "app"}
		}},
		{"foreign Environment value", func(_ *entries.Record, reader *generationReader) { reader.environmentID = ids.New(ids.KindEnvironment) }},
		{"wrong encrypted generation", func(_ *entries.Record, reader *generationReader) { reader.generationID = ids.New(ids.KindConfig) }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			badRecord, badReader := record, reader
			tc.change(&badRecord, &badReader)
			if refs, guards, err := Capture(t.Context(), badReader, environmentID, 9, []entries.Record{badRecord}, approved); err == nil ||
				len(refs) != 0 ||
				len(guards) != 0 {
				t.Fatalf("unexpected admission: %v %v %v", refs, guards, err)
			}
		})
	}
}

func TestFinalEntryRemovalPermitsNewPreviewWithoutRetainedSecret(t *testing.T) {
	environmentID, serviceID := ids.New(ids.KindEnvironment), ids.New(ids.KindService)
	canonical := taskmaterialization.Record{
		EnvironmentID: environmentID, Destination: environmentfile.EnvFileName(environmentID),
		OutputKind: taskmaterialization.OutputGeneratedEnvironment, Mode: uint32(entrymaterialization.ModePrivate),
		Source: taskmaterialization.Source{Kind: taskmaterialization.SourceGeneratedEnvironment,
			GeneratedEnvironment: &taskmaterialization.GeneratedEnvironmentValueReference{FormatVersion: 1}},
	}
	tombstone := taskmaterialization.Record{
		EnvironmentID: environmentID, ServiceID: serviceID, ServiceName: ServiceName,
		Destination: environmentfile.ServiceEnvFileName(environmentID, ServiceName),
		OutputKind:  taskmaterialization.OutputRemoveGeneratedEnv, Mode: uint32(entrymaterialization.ModePrivate),
		SHA256: fmt.Sprintf("%x", sha256.Sum256(nil)),
		Source: taskmaterialization.Source{Kind: taskmaterialization.SourceRemoval},
	}
	if err := ValidatePriorFiles(t.Context(), nil, []taskmaterialization.Record{canonical, tombstone}, environmentID, serviceID, 9, nil); err != nil {
		t.Fatalf("acknowledged removal tombstone rejected: %v", err)
	}
	pendingRemoval := tombstone
	pendingRemoval.OutputKind = taskmaterialization.OutputGeneratedEnvironment
	pendingRemoval.Source = taskmaterialization.Source{Kind: taskmaterialization.SourceGeneratedEnvironment,
		GeneratedEnvironment: &taskmaterialization.GeneratedEnvironmentValueReference{
			FormatVersion: 1, Values: []taskmaterialization.GeneratedEnvironmentEntryReference{{
				Name: "RUNTIME_TOKEN", Value: taskmaterialization.EntryValueReference{EntryID: ids.New(ids.KindEnvEntry),
					ValueGenerationID: ids.New(ids.KindConfig), Storage: taskmaterialization.EntryValueStorageSecret},
			}},
		}}
	if err := ValidatePriorFiles(t.Context(), nil, []taskmaterialization.Record{canonical, pendingRemoval}, environmentID, serviceID, 9, nil); err == nil {
		t.Fatal("nonempty acknowledged configuration could survive final Entry removal")
	}
}
