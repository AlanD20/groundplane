package backupconfiguration

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"fmt"

	"github.com/AlanD20/groundplane/internal/common/backupconfig"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/core"
	"github.com/AlanD20/groundplane/internal/infra/etcd/entries"
	"github.com/AlanD20/groundplane/internal/infra/etcd/entryvalues"
	"github.com/AlanD20/groundplane/internal/infra/etcd/recordcodec"
)

const configRestoreAliasStorage = "alias"

// A receipt pins Entry metadata and any original immutable value. An alias
// receipt binds the definition alone because the literal owns its generation.
type ConfigRestoreEntryReceipt struct {
	Owner          ConfigRestoreTransferOwner `json:"owner"`
	Ordinal        uint32                     `json:"ordinal"`
	EntryID        string                     `json:"entry_id"`
	Secret         bool                       `json:"secret"`
	ValueStorage   string                     `json:"value_storage,omitempty"`
	MetadataSHA256 string                     `json:"metadata_sha256"`
	ValueSizeBytes uint64                     `json:"value_size_bytes"`
	ValueSHA256    string                     `json:"value_sha256"`
	StoredSHA256   string                     `json:"stored_sha256"`
}

type ConfigRestoreEntryCursor struct {
	Owner       ConfigRestoreTransferOwner `json:"owner"`
	LastOrdinal uint32                     `json:"last_ordinal"`
	LastEntryID string                     `json:"last_entry_id"`
}

func ConfigRestoreEntryReceiptKey(owner ConfigRestoreTransferOwner, ordinal uint32) string {
	return configTransferPrefix(owner.Transfer.Binding) + fmt.Sprintf("restore-entry/%08d", ordinal)
}

func ConfigRestoreEntryCursorKey(owner ConfigRestoreTransferOwner) string {
	return configTransferPrefix(owner.Transfer.Binding) + "restore-entry-cursor"
}

func (receipt ConfigRestoreEntryReceipt) ValueKey() string {
	if receipt.ValueStorage == configRestoreAliasStorage {
		return ""
	}
	if receipt.valueEncrypted() {
		return entryvalues.SecretKey(receipt.EntryID, receipt.Owner.GenerationID)
	}
	return entryvalues.PlainKey(receipt.EntryID, receipt.Owner.GenerationID)
}

func (receipt ConfigRestoreEntryReceipt) valueEncrypted() bool {
	switch receipt.ValueStorage {
	case "secret":
		return true
	case "plain":
		return false
	default:
		return receipt.Secret
	}
}

func encodeConfigRestoreEntryReceipt(receipt ConfigRestoreEntryReceipt) ([]byte, error) {
	if ValidateConfigRestoreTransferOwner(receipt.Owner) != nil || receipt.Ordinal == 0 ||
		receipt.Ordinal > backupconfig.MaxEntries ||
		ids.Validate(ids.KindEnvEntry, receipt.EntryID) != nil ||
		receipt.ValueSizeBytes > backupconfig.MaxSelectedValueBytes ||
		!recordcodec.ValidSHA256(receipt.MetadataSHA256) {
		return nil, captureSnapshotConflict()
	}
	if receipt.ValueStorage == configRestoreAliasStorage {
		if receipt.ValueSizeBytes != 0 || receipt.ValueSHA256 != "" || receipt.StoredSHA256 != "" {
			return nil, captureSnapshotConflict()
		}
		return recordcodec.Encode("backup-config-restore-entry", receipt)
	}
	if receipt.ValueStorage != "" && receipt.ValueStorage != "plain" && receipt.ValueStorage != "secret" {
		return nil, captureSnapshotConflict()
	}
	if !recordcodec.ValidSHA256(receipt.StoredSHA256) ||
		receipt.Secret && (receipt.ValueSizeBytes != 0 || receipt.ValueSHA256 != "") ||
		!receipt.Secret && !recordcodec.ValidSHA256(receipt.ValueSHA256) {
		return nil, captureSnapshotConflict()
	}
	return recordcodec.Encode("backup-config-restore-entry", receipt)
}

func configRestoreEntryReceipt(
	owner ConfigRestoreTransferOwner,
	ordinal uint32,
	record entries.Record,
) (ConfigRestoreEntryReceipt, error) {
	storage := configRestoreValueStorage(record.Entry.Encryption)
	generationID := owner.GenerationID
	if record.Entry.Source.Kind == core.SourceEntryRef {
		storage = configRestoreAliasStorage
		generationID = ""
	}
	if record.EnvironmentID != owner.EnvironmentID || record.CurrentValueGenerationID != generationID {
		return ConfigRestoreEntryReceipt{}, captureSnapshotConflict()
	}
	metadata, err := entries.EncodeRecord(record)
	if err != nil {
		return ConfigRestoreEntryReceipt{}, err
	}
	digest := sha256.Sum256(metadata)
	clear(metadata)
	return ConfigRestoreEntryReceipt{Owner: owner, Ordinal: ordinal, EntryID: record.Entry.ID,
		Secret: record.Entry.Secret, ValueStorage: storage, MetadataSHA256: hex.EncodeToString(digest[:])}, nil
}

func decodeConfigRestoreEntryReceipt(raw []byte) (ConfigRestoreEntryReceipt, error) {
	receipt, err := recordcodec.Decode[ConfigRestoreEntryReceipt](raw, "backup-config-restore-entry")
	if err != nil || len(raw) > 8192 {
		return ConfigRestoreEntryReceipt{}, captureSnapshotConflict()
	}
	canonical, err := encodeConfigRestoreEntryReceipt(receipt)
	if err != nil || !bytes.Equal(canonical, raw) {
		return ConfigRestoreEntryReceipt{}, captureSnapshotConflict()
	}
	return receipt, nil
}

func encodeConfigRestoreEntryCursor(cursor ConfigRestoreEntryCursor) ([]byte, error) {
	if ValidateConfigRestoreTransferOwner(cursor.Owner) != nil || cursor.LastOrdinal == 0 ||
		cursor.LastOrdinal > backupconfig.MaxEntries ||
		ids.Validate(ids.KindEnvEntry, cursor.LastEntryID) != nil {
		return nil, captureSnapshotConflict()
	}
	return recordcodec.Encode("backup-config-restore-entry-cursor", cursor)
}

func decodeConfigRestoreEntryCursor(raw []byte) (ConfigRestoreEntryCursor, error) {
	cursor, err := recordcodec.Decode[ConfigRestoreEntryCursor](raw, "backup-config-restore-entry-cursor")
	if err != nil || len(raw) > 8192 {
		return ConfigRestoreEntryCursor{}, captureSnapshotConflict()
	}
	canonical, err := encodeConfigRestoreEntryCursor(cursor)
	if err != nil || !bytes.Equal(canonical, raw) {
		return ConfigRestoreEntryCursor{}, captureSnapshotConflict()
	}
	return cursor, nil
}
