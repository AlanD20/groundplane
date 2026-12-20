package backupsecrets

import (
	"context"
	"crypto/sha256"
	"slices"

	"github.com/AlanD20/groundplane/internal/common/backupsecret"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/core"
	"github.com/AlanD20/groundplane/internal/infra/etcd/backupruntime"
	"github.com/AlanD20/groundplane/internal/infra/etcd/entryvalues"
	"github.com/AlanD20/groundplane/internal/infra/etcd/environmentprojection"
	"github.com/AlanD20/groundplane/internal/infra/etcd/hierarchy"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

type MySQLInstancePasswordEvidence struct {
	Encrypted entryvalues.SecretGeneration
	Slot      *agentpb.RevisionDigest
}

func (e *MySQLInstancePasswordEvidence) Clear() {
	if e != nil {
		clear(e.Encrypted.Ciphertext)
		e.Encrypted.Ciphertext = nil
	}
}

// ReadMySQLInstanceBackupPassword selects the protected generation acknowledged
// in the exact applied projection. The caller owns the returned ciphertext.
func ReadMySQLInstanceBackupPassword(ctx context.Context, store backupSecretResolutionStore,
	environmentID, serviceID string, revision int64, runtime *agentpb.RevisionDigest,
) (MySQLInstancePasswordEvidence, error) {
	if store == nil || revision <= 0 || ids.Validate(ids.KindEnvironment, environmentID) != nil ||
		ids.Validate(ids.KindService, serviceID) != nil || runtime.GetModRevision() <= 0 ||
		runtime.GetModRevision() > revision || len(runtime.GetSha256()) != sha256.Size {
		return MySQLInstancePasswordEvidence{}, invalidInstancePasswordEvidence()
	}
	key := environmentprojection.EnvironmentComposeProjectionStorageKey(environmentID)
	read, err := getBackupSecretManyOwned(ctx, store, []string{key}, revision)
	if err != nil {
		return MySQLInstancePasswordEvidence{}, err
	}
	defer keyvalue.ClearValues(read.Values)
	if !backupSecretRecordMatches(read.Values[0], runtime) {
		return MySQLInstancePasswordEvidence{}, invalidInstancePasswordEvidence()
	}
	applied, err := environmentprojection.DecodeEnvironmentComposeProjectionStorage(read.Values[0].Value)
	if err != nil || applied.EnvironmentID != environmentID || applied.BackingRuntime == nil ||
		applied.BackingRuntime.ServiceID != serviceID || applied.BackingRuntime.Adapter != "mysql" {
		return MySQLInstancePasswordEvidence{}, invalidInstancePasswordEvidence()
	}
	var entryID, generationID string
	found := false
	for _, record := range applied.Entries {
		if record.Entry.Key != "MYSQL_ROOT_PASSWORD" {
			continue
		}
		if found || record.EnvironmentID != environmentID || record.Entry.Kind != core.EntryKindEnv ||
			!record.Entry.Secret || !record.Entry.Encrypted() || record.Entry.Source.Kind != core.SourceSecretRef ||
			!slices.Equal(record.Entry.Exposure, []string{"all"}) {
			return MySQLInstancePasswordEvidence{}, invalidInstancePasswordEvidence()
		}
		found = true
		entryID, generationID = record.Entry.ID, record.CurrentValueGenerationID
	}
	if ids.Validate(ids.KindEnvEntry, entryID) != nil || ids.Validate(ids.KindConfig, generationID) != nil {
		return MySQLInstancePasswordEvidence{}, invalidInstancePasswordEvidence()
	}
	value, err := getBackupSecretManyOwned(ctx, store, []string{entryvalues.SecretKey(entryID, generationID)}, revision)
	if err != nil {
		return MySQLInstancePasswordEvidence{}, err
	}
	defer keyvalue.ClearValues(value.Values)
	record := value.Values[0]
	if record == nil || record.ModRevision <= 0 || record.ModRevision > runtime.GetModRevision() {
		return MySQLInstancePasswordEvidence{}, invalidInstancePasswordEvidence()
	}
	password, err := entryvalues.DecodeSecret(record.Value)
	if err != nil || password.EnvironmentID != environmentID || password.EntryID != entryID ||
		password.GenerationID != generationID {
		clear(password.Ciphertext)
		return MySQLInstancePasswordEvidence{}, invalidInstancePasswordEvidence()
	}
	digest := sha256.Sum256(record.Value)
	return MySQLInstancePasswordEvidence{
		Encrypted: password,
		Slot:      &agentpb.RevisionDigest{ModRevision: record.ModRevision, Sha256: digest[:]},
	}, nil
}

func (reader *Reader) resolveInstancePassword(
	ctx context.Context,
	evidence *Evidence,
	authority *agentpb.BackupStepAuthority,
	stepIndex int,
) error {
	if evidence.Run == nil || evidence.Run.Sources[stepIndex].Kind != backupruntime.BackupRuntimeSourceInstance {
		return nil
	}
	source := evidence.Run.Sources[stepIndex]
	snapshot := source.Snapshot.Instance
	capture := authority.GetCapture()
	instance := capture.GetInstance()
	if snapshot == nil || instance == nil || evidence.Project.Kind != hierarchy.ProjectKindBacking ||
		evidence.Project.TenantID != "" || evidence.Project.ID != snapshot.BackingProjectID ||
		evidence.Environment.ProjectID != evidence.Project.ID || evidence.Environment.Name != "main" ||
		evidence.Environment.ID != snapshot.BackingEnvironmentID || evidence.Run.EnvironmentID != evidence.Environment.ID ||
		capture.GetResource().
			GetResourceId() !=
			snapshot.BackingServiceID || snapshot.BackingServiceID != source.TargetID {
		return invalidInstancePasswordEvidence()
	}
	mysql := instance.GetMysql()
	if source.Format == backupruntime.BackupRuntimeFormatPostgresInstance && instance.GetPostgres() != nil &&
		mysql == nil {
		return nil
	}
	if source.Format != backupruntime.BackupRuntimeFormatMySQLInstance || mysql == nil ||
		mysql.GetBackupAccount() != "root" || mysql.GetPasswordSlotId() != backupsecret.MySQLInstanceBackupPasswordSlotID {
		return invalidInstancePasswordEvidence()
	}
	password, err := ReadMySQLInstanceBackupPassword(ctx, reader.store,
		evidence.Environment.ID, source.TargetID, evidence.ReadRevision, instance.GetRuntime())
	if err != nil {
		return err
	}
	if !proto.Equal(password.Slot, mysql.GetPasswordSlot()) {
		password.Clear()
		return invalidInstancePasswordEvidence()
	}
	evidence.MySQLInstancePassword = &password
	return nil
}

func invalidInstancePasswordEvidence() error {
	return errs.New(errs.KindStateConflict, "instance backup credential authority is unavailable or changed")
}
