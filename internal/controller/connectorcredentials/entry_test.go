package connectorcredentials

import (
	"bytes"
	"context"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/controller/secretvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/entryvalues"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

func TestOpenEncryptedEntryReportsInvalidCredentialInput(t *testing.T) {
	cipher := entryTestCipher{}
	protector, err := secretvalue.NewProtector(cipher, cipher)
	if err != nil {
		t.Fatal(err)
	}
	environment := ids.New(ids.KindEnvironment)
	generation := &agentpb.BackupConnectorEntryGeneration{
		EntryId: ids.New(ids.KindEnvEntry), GenerationId: ids.New(ids.KindConfig), Encrypted: true,
	}
	for _, plaintext := range [][]byte{nil, {0xff}, []byte("valid-test-value")} {
		envelope, err := protector.Seal(t.Context(), plaintext)
		if err != nil {
			t.Fatal(err)
		}
		metadata := envelope.Metadata()
		raw, err := entryvalues.EncodeSecret(entryvalues.SecretGeneration{
			EnvironmentID: environment, EntryID: generation.GetEntryId(), GenerationID: generation.GetGenerationId(),
			EnvelopeVersion: uint8(metadata.Version), Cipher: string(metadata.Cipher),
			DigestAlgorithm: string(metadata.Digest.Algorithm), CiphertextSHA256: metadata.Digest.Value,
			Ciphertext: envelope.Ciphertext(), CreatedAt: time.Now().UTC(),
		})
		if err != nil {
			t.Fatal(err)
		}
		value, err := OpenEntry(t.Context(), protector, environment, generation, raw)
		if bytes.Equal(plaintext, []byte("valid-test-value")) {
			if err != nil || !bytes.Equal(value, plaintext) {
				t.Fatal("valid protected credential did not open")
			}
		} else if kind, _ := errs.KindOf(err); value != nil || kind != errs.KindValidationFailed {
			t.Fatalf("invalid protected credential: got %v, want validation error", err)
		}
	}
}

type entryTestCipher struct{}

func (entryTestCipher) Seal(_ context.Context, value []byte) ([]byte, error) {
	return append([]byte{1}, value...), nil
}

func (entryTestCipher) Open(_ context.Context, value []byte) ([]byte, error) {
	return bytes.Clone(value[1:]), nil
}
