// Package connectorcredentials opens Connector inputs within the Controller.
package connectorcredentials

import (
	"context"
	"unicode/utf8"

	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/controller/secretvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/entryvalues"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

// OpenEntry opens exactly one captured Entry generation. The returned bytes
// belong to the caller, which must clear them when finished.
func OpenEntry(ctx context.Context, protector *secretvalue.Protector, environmentID string,
	generation *agentpb.BackupConnectorEntryGeneration, encoded []byte,
) ([]byte, error) {
	matches := func(owner, id, revision string) bool {
		return owner == environmentID && id == generation.GetEntryId() && revision == generation.GetGenerationId()
	}
	if !generation.GetEncrypted() {
		record, err := entryvalues.DecodePlain(encoded)
		if err != nil || !matches(record.EnvironmentID, record.EntryID, record.GenerationID) {
			clear(record.Content)
			return nil, invalidEntryEvidence()
		}
		if err := validateEntryValue(record.Content); err != nil {
			clear(record.Content)
			return nil, err
		}
		return record.Content, nil
	}
	record, err := entryvalues.DecodeSecret(encoded)
	if err != nil || !matches(record.EnvironmentID, record.EntryID, record.GenerationID) {
		clear(record.Ciphertext)
		return nil, invalidEntryEvidence()
	}
	envelope, err := secretvalue.RestoreOwned(secretvalue.Metadata{
		Version: secretvalue.EnvelopeVersion(record.EnvelopeVersion),
		Cipher:  secretvalue.CipherSuite(record.Cipher),
		Digest: secretvalue.Digest{
			Algorithm: secretvalue.DigestAlgorithm(record.DigestAlgorithm),
			Value:     record.CiphertextSHA256,
		},
	}, record.Ciphertext)
	if err != nil {
		return nil, err
	}
	defer envelope.Clear()
	var value []byte
	// The Protector redacts callback errors. Return input validation separately.
	var validationErr error
	err = protector.OpenOwned(ctx, &envelope, func(plaintext []byte) error {
		validationErr = validateEntryValue(plaintext)
		if validationErr == nil {
			value = append([]byte(nil), plaintext...)
		}
		return nil
	})
	if err != nil {
		clear(value)
		return nil, err
	}
	return value, validationErr
}

func validateEntryValue(value []byte) error {
	if len(value) == 0 || len(value) > int(executionplan.MaximumBackupSecretCredentialBytes) || !utf8.Valid(value) {
		return errs.New(errs.KindValidationFailed, "Connector credential Entry must contain a non-empty UTF-8 value")
	}
	return nil
}

func invalidEntryEvidence() error {
	return errs.New(errs.KindInternal, "Connector credential Entry evidence is inconsistent")
}
