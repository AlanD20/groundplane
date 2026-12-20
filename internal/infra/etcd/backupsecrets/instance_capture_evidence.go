package backupsecrets

import (
	"github.com/AlanD20/groundplane/internal/core"
	backingrecords "github.com/AlanD20/groundplane/internal/infra/etcd/backingservices"
	"github.com/AlanD20/groundplane/internal/infra/etcd/backupplanning"
	"github.com/AlanD20/groundplane/internal/infra/etcd/backuppolicy"
	"github.com/AlanD20/groundplane/internal/infra/etcd/backupruntime"
	"github.com/AlanD20/groundplane/internal/infra/etcd/blueprints"
	"github.com/AlanD20/groundplane/internal/infra/etcd/deletions"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/servicefactauthority"
	"github.com/AlanD20/groundplane/internal/infra/etcd/services"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

type instanceCaptureKeys struct {
	head, runtime, intent, deletion, environmentIndex, identityIndex, managedInstallation string
}

func instanceCaptureEvidenceKeys(source backupruntime.BackupRunSourceAttemptRecord) (instanceCaptureKeys, error) {
	snapshot := source.Snapshot.Instance
	kind := backupplanning.InstanceRuntimeKind(source.Format)
	if snapshot == nil || kind == 0 {
		return instanceCaptureKeys{}, backupruntime.CorruptBackupRuntimeRecord()
	}
	envID, serviceID := snapshot.BackingEnvironmentID, snapshot.BackingServiceID
	keys := instanceCaptureKeys{
		head:             blueprints.EnvironmentBlueprintHeadKey(envID),
		runtime:          servicefactauthority.Key(kind, envID, serviceID),
		intent:           services.ServiceRuntimeKey(serviceID),
		deletion:         deletions.TombstoneKey(deletions.BackingServiceTombstoneKind, snapshot.BackingProjectID),
		environmentIndex: backuppolicy.BackupSourceEnvironmentKey(envID, source.SourceID),
		identityIndex:    backuppolicy.BackupSourceIdentityKey(envID, core.BackupSourceInstance, serviceID),
	}
	if source.Format == backupruntime.BackupRuntimeFormatPostgresInstance {
		keys.managedInstallation = backingrecords.ManagedPostgresInstallationKey(snapshot.BackingProjectID)
	}
	return keys, nil
}

func planInstanceCaptureKeys(
	dynamic *backupSecretDynamicRead,
	source backupruntime.BackupRunSourceAttemptRecord,
) error {
	keys, err := instanceCaptureEvidenceKeys(source)
	if err != nil {
		return err
	}
	for _, key := range []string{keys.head, keys.runtime, keys.intent, keys.deletion, keys.environmentIndex, keys.identityIndex} {
		dynamic.add(key)
	}
	if keys.managedInstallation != "" {
		dynamic.add(keys.managedInstallation)
	}
	return nil
}

func validateInstanceCaptureEvidence(result *keyvalue.GetManyResult, dynamic *backupSecretDynamicRead,
	source backupruntime.BackupRunSourceAttemptRecord, step *agentpb.BackupCaptureAuthority,
) error {
	keys, err := instanceCaptureEvidenceKeys(source)
	if err != nil {
		return err
	}
	value := func(key string) *keyvalue.KeyValue {
		index, ok := dynamic.index[key]
		if !ok {
			return nil
		}
		return result.Values[index]
	}
	snapshot := source.Snapshot.Instance
	primary := step.GetInstance().GetPostgres().GetManagedPrimary()
	if !snapshot.MatchesManagedPostgresPrimary(primary) {
		return errs.New(
			errs.KindStateConflict,
			"instance backup credential authority differs from its captured PostgreSQL primary",
		)
	}
	if keys.managedInstallation != "" {
		index, found := dynamic.index[keys.managedInstallation]
		if !found || keyvalue.RevisionOf(result.Values[index]) != snapshot.ManagedPrimaryRevision {
			return errs.New(errs.KindStateConflict, "instance backup Managed PostgreSQL primary changed")
		}
	}
	scope := dynamic.scope.GetServices()
	envIndex, identityIndex := value(keys.environmentIndex), value(keys.identityIndex)
	if len(scope) != 1 || value(keys.deletion) != nil ||
		envIndex == nil || string(envIndex.Value) != source.SourceID || identityIndex == nil || string(identityIndex.Value) != source.SourceID ||
		!backupSecretRecordMatches(value(keys.head), step.GetResource().GetResource()) ||
		!backupSecretRecordMatches(value(keys.runtime), step.GetInstance().GetRuntime()) ||
		!backupSecretRecordMatches(value(keys.intent), scope[0].GetPriorRuntimeIntent().GetIntent()) {
		return errs.New(errs.KindStateConflict, "instance backup target evidence changed")
	}
	intent, err := services.DecodeServiceRuntimeRecord(value(keys.intent).Value)
	if err != nil || intent.EnvironmentID != source.Snapshot.Instance.BackingEnvironmentID ||
		intent.ServiceID != source.TargetID || intent.Runtime.RuntimeIntent != "running" {
		return errs.New(errs.KindStateConflict, "instance backup requires a running database runtime")
	}
	return nil
}
