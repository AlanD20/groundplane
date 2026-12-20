package backupartifact

import (
	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/backupobject"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

// NewPostgresLogicalReplacementAuthority binds a read to the exact custom dump
// approved for private replacement storage. No live Restore target is accepted.
func NewPostgresLogicalReplacementAuthority(
	plan backingchange.Plan,
	selected *agentpb.BackupInstanceRestoreArtifact,
) (*RestoreAuthority, error) {
	if plan.Operation != backingchange.ReplaceWithDatabase {
		return nil, invalidRestore()
	}
	if err := executionplan.ValidateBackupInstanceRestoreArtifactForPlan(plan, selected); err != nil {
		return nil, err
	}
	logical := selected.GetPostgresLogicalReplacement()
	object := selected.GetObject()
	evidence := selected.GetExpectedEvidence()
	archive := logical.GetExpectedArchive()
	encryption := selected.GetEncryption()
	artifact := backupobject.Artifact{
		Key: object.GetObjectKey(), EnvironmentID: logical.GetSourceEnvironmentId(),
		SourceID: selected.GetSourceId(), RecoveryPointID: selected.GetPointId(),
		SourceFormat: backupobject.SourceFormatPostgresCustom, Encryption: backupobject.EncryptionNone,
		SourceServerVersion: archive.GetSourceServerVersion(), BackupToolVersion: archive.GetBackupToolVersion(),
		Evidence: backupobject.Evidence{
			SourceSizeBytes: evidence.GetSourceSizeBytes(), StoredSizeBytes: evidence.GetStoredSizeBytes(),
		},
	}
	copy(artifact.Evidence.SourceSHA256[:], evidence.GetSourceSha256())
	copy(artifact.Evidence.StoredSHA256[:], evidence.GetStoredSha256())
	if encryption.GetKind() == agentpb.BackupEncryption_BACKUP_ENCRYPTION_AGE {
		era := encryption.GetKeyEra()
		artifact.Encryption, artifact.KeyEra = backupobject.EncryptionAge, &era
	}
	discriminator, err := discriminatorFromWire(object)
	if err != nil {
		return nil, err
	}
	owned := backupobject.Object{Artifact: artifact, Discriminator: discriminator}
	if err := owned.Validate(); err != nil {
		return nil, err
	}
	return &RestoreAuthority{logicalEncryption: proto.CloneOf(encryption), object: owned}, nil
}
