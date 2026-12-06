package backupsecrets

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/core"
	"github.com/AlanD20/groundplane/internal/infra/etcd/connectors"
	"github.com/AlanD20/groundplane/internal/infra/etcd/entryvalues"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

// Rationale: a rotated Connector Entry must preserve the already accepted
// Backup's credential selection, including on retry.
func TestEntryCredentialDeliveryUsesOnlySealedGeneration(t *testing.T) {
	t.Parallel()

	now := time.Unix(1, 0).UTC()
	environmentID := ids.NewAt(ids.KindEnvironment, now, 1)
	entryID := ids.NewAt(ids.KindEnvEntry, now, 2)
	generationID := ids.NewAt(ids.KindConfig, now, 3)
	encode := func(value string) []byte {
		t.Helper()
		digest := sha256.Sum256([]byte(value))
		encoded, err := entryvalues.EncodePlain(entryvalues.PlainGeneration{
			EnvironmentID: environmentID, EntryID: entryID, GenerationID: generationID,
			Content: []byte(value), PlaintextSHA256: hex.EncodeToString(digest[:]), CreatedAt: now,
		})
		if err != nil {
			t.Fatal(err)
		}
		return encoded
	}
	accepted := encode("credential-at-acceptance")
	replacement := encode("credential-after-rotation")
	digest := sha256.Sum256(accepted)
	expectedKey := entryvalues.PlainKey(entryID, generationID)
	record := connectors.Record{Connector: core.Connector{
		EnvironmentID: environmentID,
		Credentials: map[core.ConnectorCredentialName]core.ConnectorCredential{
			core.ConnectorCredentialAccessKey: {Kind: core.ConnectorCredentialEntry, EntryID: entryID},
			core.ConnectorCredentialSecretKey: {Kind: core.ConnectorCredentialDirect},
		},
	}}
	authority := &agentpb.BackupConnectorAuthority{
		AccessKeyEntryGeneration: &agentpb.BackupConnectorEntryGeneration{
			EntryId: entryID, GenerationId: generationID,
		},
		AccessKeySlot: &agentpb.RevisionDigest{ModRevision: 3, Sha256: digest[:]},
	}
	for _, test := range []struct {
		name        string
		value       []byte
		wantFailure bool
	}{
		{name: "accepted generation is still available", value: accepted},
		{name: "generation was removed", wantFailure: true},
		{name: "different value cannot satisfy the sealed slot", value: replacement, wantFailure: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			store := secretOwnedGetManyStoreFunc(func(_ context.Context,
				request keyvalue.GetManyRequest,
			) (*keyvalue.GetManyResult, error) {
				if len(request.Keys) != 1 || request.Keys[0] != expectedKey || request.Revision != 9 {
					t.Fatal("delivery did not use the sealed generation at the grant revision")
				}
				var value *keyvalue.KeyValue
				if test.value != nil {
					value = &keyvalue.KeyValue{
						Key:         expectedKey,
						Value:       append([]byte(nil), test.value...),
						ModRevision: 3,
					}
				}
				return &keyvalue.GetManyResult{ReadRevision: 9, Values: []*keyvalue.KeyValue{value}}, nil
			})
			evidence := Evidence{Connector: record, ConnectorAuthority: authority}
			defer evidence.Clear()
			err := (&Reader{store: store}).resolveEntryCredentialValues(t.Context(), &evidence, 9)
			if test.wantFailure {
				if !errors.Is(err, errs.New(errs.KindStateConflict, "")) || len(evidence.EntryValues) != 0 {
					t.Fatalf("credential delivery did not fail closed: %v", err)
				}
				return
			}
			if err != nil || len(evidence.EntryValues) != 1 {
				t.Fatalf("accepted credential was unavailable: %v", err)
			}
			value, err := entryvalues.DecodePlain(evidence.EntryValues[0].Encoded)
			defer clear(value.Content)
			if err != nil || string(value.Content) != "credential-at-acceptance" {
				t.Fatal("delivery did not return the accepted credential")
			}
		})
	}
}
