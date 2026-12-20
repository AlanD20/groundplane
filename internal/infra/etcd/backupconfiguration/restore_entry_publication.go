package backupconfiguration

import (
	"context"

	"github.com/AlanD20/groundplane/internal/infra/etcd/entries"
	etcdstore "github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
)

// PrepareConfigRestoreEntryPublication proves the exact metadata and original
// staged value selected by one ordinal. The caller must also fence the complete
// generation and native publication cursor in its live mutation transaction.
func PrepareConfigRestoreEntryPublication(ctx context.Context, store interface {
	GetMany(context.Context, etcdstore.GetManyRequest) (*etcdstore.GetManyResult, error)
}, owner ConfigRestoreTransferOwner, ordinal uint32, record entries.Record, revision int64,
) ([]etcdstore.Condition, error) {
	if ctx == nil || store == nil || revision <= 0 || ValidateConfigRestoreTransferOwner(owner) != nil ||
		ordinal == 0 {
		return nil, captureSnapshotConflict()
	}
	receiptIdentity, err := configRestoreEntryReceipt(owner, ordinal, record)
	if err != nil {
		return nil, err
	}
	receiptKey := ConfigRestoreEntryReceiptKey(owner, ordinal)
	valueKey := receiptIdentity.ValueKey()
	keys := []string{receiptKey}
	if valueKey != "" {
		keys = append(keys, valueKey)
	}
	read, err := store.GetMany(ctx, etcdstore.GetManyRequest{Keys: keys, Revision: revision})
	if err != nil {
		return nil, err
	}
	if read == nil || read.ReadRevision != revision || len(read.Values) != len(keys) {
		return nil, captureSnapshotConflict()
	}
	defer etcdstore.ClearValues(read.Values)
	for index, value := range read.Values {
		if value == nil || value.Key != keys[index] || value.Version != 1 || value.ModRevision <= 0 {
			return nil, captureSnapshotConflict()
		}
	}
	receipt, err := decodeConfigRestoreEntryReceipt(read.Values[0].Value)
	if err != nil || receipt.Owner != owner || receipt.Ordinal != ordinal || receipt.EntryID != record.Entry.ID ||
		receipt.Secret != record.Entry.Secret || receipt.ValueStorage != receiptIdentity.ValueStorage ||
		receipt.MetadataSHA256 != receiptIdentity.MetadataSHA256 {
		return nil, captureSnapshotConflict()
	}
	conditions := []etcdstore.Condition{{Key: receiptKey, ModRevision: read.Values[0].ModRevision}}
	var value *etcdstore.KeyValue
	if valueKey != "" {
		value = read.Values[1]
		if read.Values[0].ModRevision != value.ModRevision {
			return nil, captureSnapshotConflict()
		}
		conditions = append(conditions, etcdstore.Condition{Key: valueKey, ModRevision: value.ModRevision})
	}
	stored, err := decodeConfigRestoreStoredValue(receipt, value)
	if stored.Plain != nil {
		clear(stored.Plain.Content)
	}
	if stored.Secret != nil {
		clear(stored.Secret.Ciphertext)
	}
	if err != nil {
		return nil, err
	}
	return conditions, nil
}
