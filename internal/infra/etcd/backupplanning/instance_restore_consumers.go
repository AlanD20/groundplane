package backupplanning

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"slices"
	"strings"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/core"
	"github.com/AlanD20/groundplane/internal/infra/etcd/attachments"
	"github.com/AlanD20/groundplane/internal/infra/etcd/backingservices"
	"github.com/AlanD20/groundplane/internal/infra/etcd/backupruntime"
	"github.com/AlanD20/groundplane/internal/infra/etcd/deletions"
	"github.com/AlanD20/groundplane/internal/infra/etcd/environmentfence"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/pkg/errs"
)

type InstanceRestoreConsumerSelection struct {
	ReadRevision int64
	Consumers    []InstanceRestoreConsumer
	Conditions   []keyvalue.Condition
}

// InstanceRestoreConsumer seals one acknowledged connection. Credential facts
// remain in their encrypted records; FactsRevision is zero for a factless owner.
type InstanceRestoreConsumer struct {
	AttachID               string
	EnvironmentID          string
	ProjectID              string
	TenantID               string
	ServiceID              string
	AttachRevision         int64
	AttachSHA256           string
	AppliedBindingRevision int64
	AppliedBindingSHA256   string
	CredentialAttachID     string
	CredentialRevision     int64
	CredentialSHA256       string
	FactsRevision          int64
	FactsCiphertextSHA256  string
	GrantAttachIDs         []string
	// PostgresGrantOnly identifies the selected database owner when this
	// consumer's credential no longer owns a database of its own.
	PostgresGrantOnly string `json:",omitempty"`
}

// PrepareInstanceRestoreConsumers captures the entire live Backing consumer
// closure. Publication must apply these compares while acquiring its fences.
func (planner *Planner) PrepareInstanceRestoreConsumers(
	ctx context.Context, backingProjectID string, revision int64,
) (InstanceRestoreConsumerSelection, error) {
	if planner == nil || planner.store == nil || ctx == nil || revision < 0 ||
		ids.Validate(ids.KindProject, backingProjectID) != nil {
		return InstanceRestoreConsumerSelection{}, errs.New(errs.KindValidationFailed,
			"instance restore requires an exact Backing Service")
	}
	backings, err := backingservices.NewRepository(planner.store)
	if err != nil {
		return InstanceRestoreConsumerSelection{}, err
	}
	owner, err := backings.ReadBackupOwner(ctx, backingProjectID, revision)
	if err != nil {
		return InstanceRestoreConsumerSelection{}, err
	}
	snapshot := &restoreSnapshot{
		fixedSnapshotStore: fixedSnapshotStore{store: planner.store, revision: owner.ReadRevision},
		conditions:         make(map[string]int64, len(owner.Conditions)+16),
	}
	for _, condition := range owner.Conditions {
		snapshot.conditions[condition.Key] = condition.ModRevision
	}
	return captureInstanceRestoreConsumers(ctx, snapshot, owner)
}

type instanceRestoreAttach struct {
	record   attachments.Record
	revision int64
	digest   string
}

func captureInstanceRestoreConsumers(
	ctx context.Context, snapshot *restoreSnapshot, owner backingservices.BackupOwner,
) (InstanceRestoreConsumerSelection, error) {
	// All direct and Blueprint bindings publish this Zone epoch with their
	// reverse indexes. Comparing existing rows alone misses a new index key.
	if _, err := attachments.BackingZoneCreationCondition(ctx, snapshot, owner.BackingNetworkID, owner.ReadRevision); err != nil {
		return InstanceRestoreConsumerSelection{}, err
	}
	zoneDeletion, err := snapshot.Get(
		ctx,
		deletions.TombstoneKey(string(deletions.DeletionTargetZone), owner.BackingNetworkID),
	)
	if err != nil {
		return InstanceRestoreConsumerSelection{}, err
	}
	if zoneDeletion.Entry != nil {
		clear(zoneDeletion.Entry.Value)
		return InstanceRestoreConsumerSelection{}, instanceConsumerConflict("Backing Zone deletion is in progress")
	}
	projectIndex, err := readInstanceRestoreConsumerIndex(
		ctx,
		snapshot,
		attachments.AttachBackingProjectPrefix(owner.ProjectID),
	)
	if err != nil {
		return InstanceRestoreConsumerSelection{}, err
	}
	serviceIndex, err := readInstanceRestoreConsumerIndex(
		ctx,
		snapshot,
		attachments.AttachBackingServiceKey(owner.ServiceID, ""),
	)
	if err != nil {
		return InstanceRestoreConsumerSelection{}, err
	}
	if !slices.Equal(projectIndex, serviceIndex) {
		return InstanceRestoreConsumerSelection{}, instanceConsumerConflict(
			"Backing consumer ownership indexes disagree",
		)
	}
	members := make(map[string]instanceRestoreAttach, len(projectIndex))
	for _, id := range projectIndex {
		member, err := readInstanceRestoreConsumer(ctx, snapshot, owner, id)
		if err != nil {
			return InstanceRestoreConsumerSelection{}, err
		}
		members[id] = member
	}
	result := InstanceRestoreConsumerSelection{ReadRevision: owner.ReadRevision,
		Consumers: make([]InstanceRestoreConsumer, 0, len(members))}
	checkedEnvironments := make(map[string]workexecution.Scope)
	for _, id := range projectIndex {
		member := members[id]
		if member.record.Status == core.AttachDetached {
			continue
		}
		environment := member.record.EnvironmentID
		scope, checked := checkedEnvironments[environment]
		if !checked {
			// A hierarchy-owned Detach may still have a ready Attach row.
			// Its ancestor tombstones must exclude approval in this snapshot.
			fence, err := environmentfence.LoadOrdinary(ctx, snapshot, environment, owner.ReadRevision)
			if err != nil {
				return InstanceRestoreConsumerSelection{}, err
			}
			scope = fence.Scope()
			checkedEnvironments[environment] = scope
		}
		consumer, err := captureInstanceRestoreConsumerBinding(ctx, snapshot, member, members)
		if err != nil {
			return InstanceRestoreConsumerSelection{}, err
		}
		consumer.ProjectID, consumer.TenantID = scope.ProjectID, scope.TenantID
		result.Consumers = append(result.Consumers, consumer)
	}
	result.Conditions = snapshot.compares()
	if len(result.Conditions) > keyvalue.MaximumDirectPostgresRestoreOperationsPerArm {
		return InstanceRestoreConsumerSelection{}, errs.New(errs.KindValidationFailed,
			"Backing consumer closure exceeds the cutover transaction bound")
	}
	return result, nil
}

func readInstanceRestoreConsumerIndex(ctx context.Context, snapshot *restoreSnapshot, prefix string) ([]string, error) {
	read, err := snapshot.Range(ctx, keyvalue.RangeRequest{
		Prefix: prefix, Limit: backupruntime.MaxDatabaseRestoreConsumers + 1,
	})
	if err != nil {
		return nil, err
	}
	defer keyvalue.ClearRangeValues(read.Values)
	if read.More || len(read.Values) > backupruntime.MaxDatabaseRestoreConsumers {
		return nil, errs.New(errs.KindValidationFailed, "Backing consumer closure exceeds the cutover consumer bound")
	}
	result := make([]string, 0, len(read.Values))
	for _, value := range read.Values {
		id, found := strings.CutPrefix(value.Key, prefix)
		if !found || ids.Validate(ids.KindAttach, id) != nil || string(value.Value) != id ||
			value.ModRevision <= 0 || value.ModRevision > read.ReadRevision ||
			len(result) > 0 && result[len(result)-1] >= id {
			return nil, instanceConsumerConflict("Backing consumer ownership index is invalid")
		}
		result = append(result, id)
	}
	return result, nil
}

func readInstanceRestoreConsumer(ctx context.Context, snapshot *restoreSnapshot, owner backingservices.BackupOwner,
	id string,
) (instanceRestoreAttach, error) {
	read, err := snapshot.GetMany(ctx, keyvalue.GetManyRequest{Keys: []string{
		attachments.AttachKey(id), deletions.TombstoneKey("attach", id),
	}})
	if err != nil {
		return instanceRestoreAttach{}, err
	}
	defer keyvalue.ClearValues(read.Values)
	current := read.Values[0]
	if current == nil {
		return instanceRestoreAttach{}, instanceConsumerConflict("indexed Backing consumer is unavailable")
	}
	record, err := attachments.DecodeAttachRecord(current.Value)
	if err != nil {
		return instanceRestoreAttach{}, err
	}
	if record.ID != id || record.BackingProjectID != owner.ProjectID || record.BackingServiceID != owner.ServiceID ||
		record.BackingNetworkID != owner.BackingNetworkID || record.BackingEnvironmentID != owner.EnvironmentID {
		return instanceRestoreAttach{}, instanceConsumerConflict("indexed Attach belongs to another Backing Service")
	}
	if record.Status != core.AttachReady && record.Status != core.AttachDetached {
		return instanceRestoreAttach{}, instanceConsumerConflict("Backing consumer must settle before cutover")
	}
	if err := validateInstanceRestoreAttachIndexes(ctx, snapshot, []instanceRestoreAttachIndex{
		{key: attachments.AttachOwnerKey(record.EnvironmentID, id), attachID: id},
		{key: attachments.AttachServiceKey(record.ServiceID, id), attachID: id},
	}); err != nil {
		return instanceRestoreAttach{}, err
	}
	if record.Status == core.AttachReady && read.Values[1] != nil {
		return instanceRestoreAttach{}, instanceConsumerConflict("Backing consumer ownership or deletion state changed")
	}
	return instanceRestoreAttach{record: record, revision: current.ModRevision,
		digest: instanceConsumerSHA256(current.Value)}, nil
}

func captureInstanceRestoreConsumerBinding(ctx context.Context, snapshot *restoreSnapshot, member instanceRestoreAttach,
	members map[string]instanceRestoreAttach,
) (InstanceRestoreConsumer, error) {
	consumer := member.record
	credential := members[consumer.CredentialAttachID]
	if !credential.record.OwnsCredential() || credential.record.Status != core.AttachReady ||
		credential.record.EnvironmentID != consumer.EnvironmentID {
		return InstanceRestoreConsumer{}, instanceConsumerConflict("Backing consumer credential owner is unavailable")
	}
	keys := []string{attachments.AppliedBindingKey(consumer.ID), attachments.AttachFactsKey(credential.record.ID)}
	var indexes []instanceRestoreAttachIndex
	if !consumer.OwnsCredential() {
		indexes = append(indexes, instanceRestoreAttachIndex{
			key: attachments.AttachCredentialByKey(credential.record.ID, consumer.ID), attachID: consumer.ID,
		})
	}
	for _, id := range credential.record.GrantAttachIDs {
		indexes = append(indexes, instanceRestoreAttachIndex{
			key: attachments.AttachGrantedByKey(id, credential.record.ID), attachID: credential.record.ID,
		})
	}
	if err := validateInstanceRestoreAttachIndexes(ctx, snapshot, indexes); err != nil {
		return InstanceRestoreConsumer{}, err
	}
	read, err := snapshot.GetMany(ctx, keyvalue.GetManyRequest{Keys: keys})
	if err != nil {
		return InstanceRestoreConsumer{}, err
	}
	defer keyvalue.ClearValues(read.Values)
	applied, facts := read.Values[0], read.Values[1]
	if applied == nil {
		return InstanceRestoreConsumer{}, instanceConsumerConflict("Backing consumer has no current applied binding")
	}
	binding, err := attachments.DecodeAppliedBinding(applied.Value)
	if err != nil {
		return InstanceRestoreConsumer{}, err
	}
	defer binding.Clear()
	if !sameInstanceConsumerBinding(binding.Consumer, consumer) ||
		!sameInstanceConsumerBinding(binding.Credential, credential.record) {
		return InstanceRestoreConsumer{}, instanceConsumerConflict("Backing consumer applied binding is stale")
	}
	for _, grant := range binding.Grants {
		if !sameInstanceConsumerBinding(grant, members[grant.ID].record) {
			return InstanceRestoreConsumer{}, instanceConsumerConflict("Backing consumer grant is stale")
		}
	}
	var factSHA256 string
	if (facts == nil) != (binding.Facts == nil) {
		return InstanceRestoreConsumer{}, instanceConsumerConflict("Backing consumer credential generation changed")
	}
	if facts != nil {
		envelope, err := attachments.DecodeAttachEncryptedFacts(facts.Value)
		if err != nil {
			return InstanceRestoreConsumer{}, err
		}
		defer clear(envelope.Ciphertext)
		if envelope.AttachID != credential.record.ID || envelope.CiphertextSHA256 != binding.Facts.CiphertextSHA256 {
			return InstanceRestoreConsumer{}, instanceConsumerConflict("Backing consumer credential generation changed")
		}
		factSHA256 = envelope.CiphertextSHA256
	}
	var postgresGrantOnly string
	if access := credential.record.PostgresReplacementAccess; access != nil &&
		access.Disposition == attachments.PostgresReplacementGrantOnly {
		postgresGrantOnly = access.SelectedDatabaseID
	}
	return InstanceRestoreConsumer{
		AttachID: consumer.ID, EnvironmentID: consumer.EnvironmentID, ServiceID: consumer.ServiceID,
		AttachRevision: member.revision, AttachSHA256: member.digest,
		AppliedBindingRevision: applied.ModRevision, AppliedBindingSHA256: instanceConsumerSHA256(applied.Value),
		CredentialAttachID: credential.record.ID, CredentialRevision: credential.revision, CredentialSHA256: credential.digest,
		FactsRevision: keyvalue.RevisionOf(facts), FactsCiphertextSHA256: factSHA256,
		GrantAttachIDs: slices.Clone(credential.record.GrantAttachIDs), PostgresGrantOnly: postgresGrantOnly,
	}, nil
}

type instanceRestoreAttachIndex struct {
	key, attachID string
}

// Binding creation publishes derived ownership and reverse edges with the
// Attach row and Backing Zone creation epoch. Removal deletes the indexes with
// the same canonical row. Validate indexes in the fixed read, and fence their
// supported lifecycle through the canonical Attach revisions and Zone epoch.
// Tombstones, applied binding, and facts have their own compares.
func validateInstanceRestoreAttachIndexes(
	ctx context.Context,
	snapshot *restoreSnapshot,
	indexes []instanceRestoreAttachIndex,
) error {
	if len(indexes) == 0 {
		return nil
	}
	keys := make([]string, len(indexes))
	for i, index := range indexes {
		keys[i] = index.key
	}
	read, err := snapshot.fixedSnapshotStore.GetMany(ctx, keyvalue.GetManyRequest{Keys: keys})
	if err != nil {
		return err
	}
	defer keyvalue.ClearValues(read.Values)
	for i, value := range read.Values {
		if value == nil || value.Key != keys[i] || value.ModRevision <= 0 ||
			value.ModRevision > read.ReadRevision || string(value.Value) != indexes[i].attachID {
			return instanceConsumerConflict("Backing consumer ownership or reverse index is invalid")
		}
	}
	return nil
}

func sameInstanceConsumerBinding(left, right attachments.Record) bool {
	leftDigest, leftErr := attachments.BindingDigest(left)
	rightDigest, rightErr := attachments.BindingDigest(right)
	return leftErr == nil && rightErr == nil && leftDigest == rightDigest
}

func instanceConsumerSHA256(raw []byte) string {
	digest := sha256.Sum256(raw)
	return hex.EncodeToString(digest[:])
}

func instanceConsumerConflict(message string) error {
	return errs.New(errs.KindStateConflict, message)
}
