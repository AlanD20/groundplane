package backupsources

import (
	"context"
	"slices"
	"time"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/core"
	"github.com/AlanD20/groundplane/internal/infra/etcd/backingservices"
	"github.com/AlanD20/groundplane/internal/infra/etcd/backuppolicy"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/recordcodec"
)

// InstanceSourcePreparation joins source identity to the exact Backing Service
// owner. Commit its conditions and mutations in the policy publishing
// transaction, together with the Environment mutation epoch and operation lock.
type InstanceSourcePreparation struct {
	Owner      backingservices.BackupOwner
	Source     backuppolicy.BackupSourceRecord
	Conditions []keyvalue.Condition
	Mutations  []keyvalue.Mutation
}

type instanceSourceReader interface {
	GetMany(context.Context, keyvalue.GetManyRequest) (*keyvalue.GetManyResult, error)
}

// ReadInstanceSource resolves an existing catalog entry at the same revision
// as its Backing owner. The zero result represents an unconfigured source.
func ReadInstanceSource(
	ctx context.Context,
	store instanceSourceReader,
	owner backingservices.BackupOwner,
) (backuppolicy.BackupSourceRecord, error) {
	prepared, err := readInstanceSource(ctx, store, owner)
	return prepared.Source, err
}

func PrepareInstanceSource(
	ctx context.Context,
	store catalogStore,
	projectID string,
	revision int64,
	now time.Time,
) (InstanceSourcePreparation, error) {
	repository, err := backingservices.NewRepository(store)
	if err != nil {
		return InstanceSourcePreparation{}, err
	}
	owner, err := repository.ReadBackupOwner(ctx, projectID, revision)
	if err != nil {
		return InstanceSourcePreparation{}, err
	}
	retained, err := readInstanceSource(ctx, store, owner)
	if err != nil {
		return InstanceSourcePreparation{}, err
	}
	if retained.Source.ID != "" {
		return retained, nil
	}
	source := backuppolicy.BackupSourceRecord{
		ID: ids.New(ids.KindBackupSource), EnvironmentID: owner.EnvironmentID,
		Kind: core.BackupSourceInstance, TargetID: owner.ServiceID, CreatedAt: now.UTC(),
	}
	value, err := backuppolicy.EncodeBackupSourceRecord(source)
	if err != nil {
		return InstanceSourcePreparation{}, err
	}
	identityKey := backuppolicy.BackupSourceIdentityKey(owner.EnvironmentID, core.BackupSourceInstance, owner.ServiceID)
	keys := []string{
		backuppolicy.BackupSourceKey(source.ID),
		backuppolicy.BackupSourceEnvironmentKey(owner.EnvironmentID, source.ID),
		identityKey,
	}
	return InstanceSourcePreparation{
		Owner: owner, Source: source,
		Conditions: append(slices.Clone(owner.Conditions),
			keyvalue.Condition{Key: keys[0]}, keyvalue.Condition{Key: keys[1]}, keyvalue.Condition{Key: keys[2]}),
		Mutations: []keyvalue.Mutation{
			{Type: keyvalue.MutationPut, Key: keys[0], Value: value},
			{Type: keyvalue.MutationPut, Key: keys[1], Value: []byte(source.ID)},
			{Type: keyvalue.MutationPut, Key: keys[2], Value: []byte(source.ID)},
		},
	}, nil
}

func readInstanceSource(
	ctx context.Context,
	store instanceSourceReader,
	owner backingservices.BackupOwner,
) (InstanceSourcePreparation, error) {
	if owner.ReadRevision <= 0 || ids.Validate(ids.KindService, owner.ServiceID) != nil ||
		ids.Validate(ids.KindEnvironment, owner.EnvironmentID) != nil {
		return InstanceSourcePreparation{}, recordcodec.CorruptRecord()
	}
	identityKey := backuppolicy.BackupSourceIdentityKey(owner.EnvironmentID, core.BackupSourceInstance, owner.ServiceID)
	identity, err := store.GetMany(
		ctx,
		keyvalue.GetManyRequest{Keys: []string{identityKey}, Revision: owner.ReadRevision},
	)
	if err != nil {
		return InstanceSourcePreparation{}, err
	}
	if identity == nil || identity.ReadRevision != owner.ReadRevision || len(identity.Values) != 1 {
		return InstanceSourcePreparation{}, recordcodec.CorruptRecord()
	}
	defer keyvalue.ClearValues(identity.Values)
	index := identity.Values[0]
	if index == nil {
		return InstanceSourcePreparation{}, nil
	}
	if index.Key != identityKey || index.ModRevision <= 0 {
		return InstanceSourcePreparation{}, recordcodec.CorruptRecord()
	}
	sourceID := string(index.Value)
	if ids.Validate(ids.KindBackupSource, sourceID) != nil {
		return InstanceSourcePreparation{}, recordcodec.CorruptRecord()
	}
	keys := []string{
		backuppolicy.BackupSourceKey(sourceID),
		backuppolicy.BackupSourceEnvironmentKey(owner.EnvironmentID, sourceID),
	}
	read, err := store.GetMany(ctx, keyvalue.GetManyRequest{Keys: keys, Revision: owner.ReadRevision})
	if err != nil {
		return InstanceSourcePreparation{}, err
	}
	if read == nil || read.ReadRevision != owner.ReadRevision || len(read.Values) != len(keys) ||
		read.Values[0] == nil || read.Values[1] == nil || string(read.Values[1].Value) != sourceID ||
		read.Values[0].Key != keys[0] || read.Values[1].Key != keys[1] ||
		read.Values[0].ModRevision != index.ModRevision || read.Values[1].ModRevision != index.ModRevision {
		return InstanceSourcePreparation{}, recordcodec.CorruptRecord()
	}
	defer keyvalue.ClearValues(read.Values)
	source, err := backuppolicy.DecodeBackupSourceRecord(read.Values[0].Value)
	if err != nil || source.ID != sourceID || source.Kind != core.BackupSourceInstance ||
		source.EnvironmentID != owner.EnvironmentID || source.TargetID != owner.ServiceID {
		return InstanceSourcePreparation{}, recordcodec.CorruptRecord()
	}
	return InstanceSourcePreparation{
		Owner: owner, Source: source,
		Conditions: append(slices.Clone(owner.Conditions),
			keyvalue.Condition{Key: keys[0], ModRevision: read.Values[0].ModRevision},
			keyvalue.Condition{Key: keys[1], ModRevision: read.Values[1].ModRevision},
			keyvalue.Condition{Key: identityKey, ModRevision: index.ModRevision}),
	}, nil
}
