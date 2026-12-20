package backupplanning

import (
	"context"
	"encoding/hex"

	"github.com/AlanD20/groundplane/internal/common/backupobject"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/infra/etcd/backingservices"
	"github.com/AlanD20/groundplane/internal/infra/etcd/backupruntime"
	"github.com/AlanD20/groundplane/internal/infra/etcd/backupsources"
	etcdstore "github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

type InstanceRestoreSelectionInput struct {
	BackingProjectID string
	RecoveryPointID  string
	FixedRevision    int64
	UsesOldIdentity  bool
}

// InstanceRestoreSelection binds the exact downloadable bytes and credentials
// to an owned Backing Service. It requires no primary observation. The native
// change Task must combine these compares with candidate and consumer scope.
type InstanceRestoreSelection struct {
	Owner      backingservices.BackupOwner
	Point      etcdstore.Versioned[backupruntime.BackupRecoveryPointRecord]
	Artifact   *agentpb.BackupInstanceRestoreArtifact
	Consumers  []InstanceRestoreConsumer
	Conditions []etcdstore.Condition
}

func (planner *Planner) PrepareInstanceRestoreSelection(ctx context.Context,
	input InstanceRestoreSelectionInput,
) (InstanceRestoreSelection, error) {
	if planner == nil || planner.store == nil || ctx == nil || input.FixedRevision < 0 ||
		ids.Validate(
			ids.KindProject,
			input.BackingProjectID,
		) != nil || ids.Validate(ids.KindRecoveryPoint, input.RecoveryPointID) != nil {
		return InstanceRestoreSelection{}, errs.New(
			errs.KindValidationFailed,
			"instance restore requires an exact Backing Service and Recovery Point",
		)
	}
	backings, err := backingservices.NewRepository(planner.store)
	if err != nil {
		return InstanceRestoreSelection{}, err
	}
	owner, err := backings.ReadBackupOwner(ctx, input.BackingProjectID, input.FixedRevision)
	if err != nil {
		return InstanceRestoreSelection{}, err
	}
	snapshot := &restoreSnapshot{
		fixedSnapshotStore: fixedSnapshotStore{store: planner.store, revision: owner.ReadRevision},
		conditions:         make(map[string]int64, len(owner.Conditions)+16),
	}
	for _, condition := range owner.Conditions {
		snapshot.conditions[condition.Key] = condition.ModRevision
	}
	selected := NewPlanner(snapshot)
	source, err := backupsources.ReadInstanceSource(ctx, snapshot, owner)
	if err != nil {
		return InstanceRestoreSelection{}, err
	}
	point, err := selected.reader.GetBackupRecoveryPoint(ctx, input.RecoveryPointID)
	if err != nil {
		return InstanceRestoreSelection{}, err
	}
	if !matchesInstanceRestorePoint(owner, source.ID, point.Record) {
		return InstanceRestoreSelection{}, errs.New(
			errs.KindRecoveryPointNotFound,
			"Recovery Point was not found for this Backing Service",
		)
	}
	consumers, err := captureInstanceRestoreConsumers(ctx, snapshot, owner)
	if err != nil {
		return InstanceRestoreSelection{}, err
	}
	object, encryption, err := selected.instanceRestoreObjectAuthority(ctx, owner, point.Record, input.UsesOldIdentity)
	if err != nil {
		return InstanceRestoreSelection{}, err
	}
	evidence, archive, err := wireInstanceRestoreEvidence(point.Record)
	if err != nil {
		return InstanceRestoreSelection{}, err
	}
	artifact := &agentpb.BackupInstanceRestoreArtifact{
		BackingProjectId: owner.ProjectID,
		EnvironmentId:    owner.EnvironmentID,
		BackingServiceId: owner.ServiceID,
		SourceId:         source.ID,
		PointId:          point.Record.ID,
		PointModRevision: point.Revision,
		Object:           object,
		ExpectedEvidence: evidence,
		Archive:          archive,
		Encryption:       encryption,
		Staging: &agentpb.BackupInstanceStagingAuthority{MaxTreeBytes: archive.GetTreeSizeBytes(),
			MaxPlaintextBytes: evidence.GetSourceSizeBytes(), MaxEntries: archive.GetEntryCount()},
	}
	return InstanceRestoreSelection{Owner: owner, Point: point, Artifact: artifact,
		Consumers: consumers.Consumers, Conditions: snapshot.compares()}, nil
}

func matchesInstanceRestorePoint(
	owner backingservices.BackupOwner,
	sourceID string,
	point backupruntime.BackupRecoveryPointRecord,
) bool {
	return sourceID != "" && point.SourceKind == backupruntime.BackupRuntimeSourceInstance &&
		point.Encryption == backupruntime.BackupRuntimeEncryptionAge &&
		point.Instance.BackingProjectID == owner.ProjectID && point.EnvironmentID == owner.EnvironmentID &&
		point.TargetID == owner.ServiceID && point.SourceID == sourceID &&
		(owner.Adapter == "postgres" && point.SourceFormat == backupruntime.BackupRuntimeFormatPostgresInstance ||
			owner.Adapter == "mysql" && point.SourceFormat == backupruntime.BackupRuntimeFormatMySQLInstance)
}

func (planner *Planner) instanceRestoreObjectAuthority(ctx context.Context, owner backingservices.BackupOwner,
	point backupruntime.BackupRecoveryPointRecord, usesOldIdentity bool,
) (*agentpb.BackupObjectIdentity, *agentpb.BackupEncryptionAuthority, error) {
	_, connectorRevision, credentialRevision, hasDirect, err := planner.manualBackupConnector(
		ctx, point.ConnectorID, owner.EnvironmentID, owner.ReadRevision)
	if err != nil {
		return nil, nil, err
	}
	run := backupruntime.BackupRunRecord{EnvironmentID: owner.EnvironmentID, ConnectorID: point.ConnectorID,
		ConnectorRevision: connectorRevision, ConnectorCredentialsRevision: credentialRevision,
		ConnectorHasDirectCredentials: hasDirect, ConnectorEndpoint: point.ConnectorEndpoint,
		ConnectorBucket: point.ConnectorBucket, ConnectorPrefix: point.ConnectorPrefix,
		ConnectorRegion: point.ConnectorRegion, ConnectorPathStyle: point.ConnectorPathStyle, Encryption: point.Encryption}
	connector, err := planner.manualBackupConnectorAuthority(ctx, run, owner.ProjectID, owner.ReadRevision)
	if err != nil {
		return nil, nil, err
	}
	encryption, err := planner.configRestoreEncryption(ctx, &run, point, usesOldIdentity, owner.ReadRevision)
	if err != nil {
		return nil, nil, err
	}
	object := &agentpb.BackupObjectIdentity{
		Connector: connector,
		Bucket:    point.ConnectorBucket,
		ObjectKey: point.ObjectKey,
	}
	switch point.Object.Discriminator.Kind {
	case backupobject.DiscriminatorVersionID:
		object.Discriminator = &agentpb.BackupObjectIdentity_VersionId{
			VersionId: &agentpb.BackupS3VersionId{Value: point.Object.Discriminator.Value},
		}
	case backupobject.DiscriminatorETag:
		object.Discriminator = &agentpb.BackupObjectIdentity_Etag{
			Etag: &agentpb.BackupS3ETag{Value: point.Object.Discriminator.Value},
		}
	default:
		return nil, nil, backupruntime.CorruptBackupRuntimeRecord()
	}
	return object, encryption, nil
}

func wireInstanceRestoreEvidence(point backupruntime.BackupRecoveryPointRecord) (
	*agentpb.BackupArtifactEvidence, *agentpb.BackupInstanceArchiveEvidence, error,
) {
	if err := backupruntime.ValidateBackupRecoveryPointSnapshot(point.BackupRecoveryPointSnapshot); err != nil {
		return nil, nil, err
	}
	format := agentpb.BackupInstanceArchiveFormat_BACKUP_INSTANCE_ARCHIVE_FORMAT_POSTGRES_BASE_BACKUP_V1
	if point.SourceFormat == backupruntime.BackupRuntimeFormatMySQLInstance {
		format = agentpb.BackupInstanceArchiveFormat_BACKUP_INSTANCE_ARCHIVE_FORMAT_MYSQL_SHELL_DUMP_V1
	}
	archive := point.InstanceArchive
	digests := make([][]byte, 5)
	for index, digest := range []string{point.Evidence.SourceSHA256, point.Evidence.StoredSHA256,
		archive.CatalogInventorySHA256, archive.ContentManifestSHA256, archive.FullTreeSHA256} {
		decoded, err := hex.DecodeString(digest)
		if err != nil {
			return nil, nil, backupruntime.CorruptBackupRuntimeRecord()
		}
		digests[index] = decoded
	}
	return &agentpb.BackupArtifactEvidence{SourceSizeBytes: point.Evidence.SourceSizeBytes, SourceSha256: digests[0],
			StoredSizeBytes: point.Evidence.StoredSizeBytes, StoredSha256: digests[1]}, &agentpb.BackupInstanceArchiveEvidence{
			Format: format, AdapterContractVersion: archive.AdapterContractVersion, SourceServerVersion: archive.SourceServerVersion,
			BackupToolVersion: archive.BackupToolVersion, CatalogInventorySha256: digests[2], ContentManifestSha256: digests[3],
			FullTreeSha256: digests[4], EntryCount: archive.EntryCount, TreeSizeBytes: archive.TreeSizeBytes,
		}, nil
}
