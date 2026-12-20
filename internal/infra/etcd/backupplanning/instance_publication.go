package backupplanning

import (
	"context"
	"crypto/sha256"
	"encoding/hex"

	"github.com/AlanD20/groundplane/internal/core"
	"github.com/AlanD20/groundplane/internal/infra/etcd/backingservices"
	"github.com/AlanD20/groundplane/internal/infra/etcd/backuppolicy"
	"github.com/AlanD20/groundplane/internal/infra/etcd/backupruntime"
	"github.com/AlanD20/groundplane/internal/infra/etcd/blueprints"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/servicefactauthority"
	"github.com/AlanD20/groundplane/internal/infra/etcd/services"
	"github.com/AlanD20/groundplane/pkg/errs"
)

func InstanceRuntimeKind(format backupruntime.BackupRuntimeFormat) servicefactauthority.Kind {
	switch format {
	case backupruntime.BackupRuntimeFormatPostgresInstance:
		return servicefactauthority.BackingRuntime
	case backupruntime.BackupRuntimeFormatMySQLInstance:
		return servicefactauthority.MySQLRuntime
	default:
		return 0
	}
}

func InstancePublicationConditions(ctx context.Context, store readStore,
	source backupruntime.BackupRunSourceAttemptRecord, revision int64,
) ([]keyvalue.Condition, error) {
	snapshot := source.Snapshot.Instance
	if snapshot == nil || snapshot.BackingServiceID != source.TargetID ||
		snapshot.BackingServiceRevision != source.TargetRevision || InstanceRuntimeKind(source.Format) == 0 {
		return nil, backupruntime.CorruptBackupRuntimeRecord()
	}
	backings, err := backingservices.NewRepository(store)
	if err != nil {
		return nil, err
	}
	owner, err := backings.ReadBackupOwner(ctx, snapshot.BackingProjectID, revision)
	if err != nil {
		return nil, err
	}
	if owner.EnvironmentID != snapshot.BackingEnvironmentID || owner.ServiceID != snapshot.BackingServiceID ||
		(owner.Adapter == "postgres") != (source.Format == backupruntime.BackupRuntimeFormatPostgresInstance) {
		return nil, errs.New(errs.KindStateConflict, "Backing Service changed after instance backup preparation")
	}
	keys := []string{
		blueprints.EnvironmentBlueprintHeadKey(owner.EnvironmentID),
		servicefactauthority.Key(InstanceRuntimeKind(source.Format), owner.EnvironmentID, owner.ServiceID),
		services.ServiceRuntimeKey(owner.ServiceID),
		backuppolicy.BackupSourceEnvironmentKey(owner.EnvironmentID, source.SourceID),
		backuppolicy.BackupSourceIdentityKey(owner.EnvironmentID, core.BackupSourceInstance, owner.ServiceID),
	}
	read, err := backupruntime.NewReader(store).ReadFixedKeys(ctx, keys, revision)
	if err != nil {
		return nil, err
	}
	defer keyvalue.ClearValues(read.Values)
	head, runtime, intent := read.Values[0], read.Values[1], read.Values[2]
	if head == nil || head.ModRevision != snapshot.BackingServiceRevision ||
		!instancePublicationValueMatches(runtime, snapshot.RuntimeRevision, snapshot.RuntimeSHA256) ||
		!instancePublicationValueMatches(intent, snapshot.IntentRevision, snapshot.IntentSHA256) ||
		read.Values[3] == nil || string(read.Values[3].Value) != source.SourceID ||
		read.Values[4] == nil || string(read.Values[4].Value) != source.SourceID {
		return nil, errs.New(errs.KindStateConflict, "instance backup publication evidence changed")
	}
	desired, err := services.DecodeServiceRuntimeRecord(intent.Value)
	if err != nil || desired.EnvironmentID != owner.EnvironmentID || desired.ServiceID != owner.ServiceID ||
		desired.Runtime.RuntimeIntent != "running" {
		return nil, errs.New(errs.KindStateConflict, "instance backup requires a running database runtime")
	}
	conditions := make([]keyvalue.Condition, len(keys))
	for index, key := range keys {
		conditions[index] = keyvalue.Condition{Key: key, ModRevision: read.Values[index].ModRevision}
	}
	if source.Format != backupruntime.BackupRuntimeFormatPostgresInstance {
		if !snapshot.MatchesManagedPostgresPrimary(nil) {
			return nil, backupruntime.CorruptBackupRuntimeRecord()
		}
		return conditions, nil
	}
	primary, installRevision, primaryGuards, err := backings.ReadManagedPostgresCommandPrimary(ctx,
		snapshot.BackingProjectID, snapshot.BackingEnvironmentID, snapshot.BackingServiceID, revision)
	if err != nil {
		return nil, err
	}
	if installRevision != snapshot.ManagedPrimaryRevision || !snapshot.MatchesManagedPostgresPrimary(primary) {
		return nil, errs.New(errs.KindStateConflict, "instance backup Managed PostgreSQL primary changed")
	}
	return keyvalue.MergeExactGuards(conditions, primaryGuards)
}

func instancePublicationValueMatches(value *keyvalue.KeyValue, revision int64, expectedSHA string) bool {
	if value == nil || value.ModRevision != revision {
		return false
	}
	digest := sha256.Sum256(value.Value)
	return hex.EncodeToString(digest[:]) == expectedSHA
}
