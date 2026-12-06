package connectors

import (
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/pkg/errs"
)

// ValidateReferenceCredentialSnapshot accepts the encrypted subordinate record
// written by Connector CRUD even when no active source uses direct bytes.
// The record is never opened or bound to a credential slot in this case.
func ValidateReferenceCredentialSnapshot(record Record, value *keyvalue.KeyValue, revision int64) error {
	if HasDirectCredentials(record) {
		return errs.New(errs.KindInternal, "reference credential validation requires a reference-only Connector")
	}
	if value == nil {
		return nil
	}
	credentials, err := DecodeEncryptedCredentials(value.Value)
	defer clear(credentials.Ciphertext)
	if err != nil || credentials.ConnectorID != record.Connector.ID || value.ModRevision != revision {
		return errs.New(errs.KindStateConflict, "backup Connector credential metadata changed")
	}
	return nil
}
