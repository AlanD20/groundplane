package backupartifact

import (
	"github.com/AlanD20/groundplane/internal/common/backupobject"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

// InstanceRestoreSelection comes from an authenticated, sealed Task binding.
// The operation owns proof of that binding and of destination authority.
// These fields select the exact original object's namespace and ciphertext.
type InstanceRestoreSelection struct {
	EnvironmentID    string
	SourceID         string
	PointID          string
	Object           *agentpb.BackupObjectIdentity
	ExpectedEvidence *agentpb.BackupArtifactEvidence
	Encryption       *agentpb.BackupEncryptionAuthority
	Archive          *agentpb.BackupInstanceArchiveEvidence
	Staging          *agentpb.BackupInstanceStagingAuthority
}

// NewInstanceRestoreAuthority freezes the instance transfer's object and
// evidence, leaving assignment and destination validation with the caller.
func NewInstanceRestoreAuthority(selection InstanceRestoreSelection) (*RestoreAuthority, error) {
	owned := selection.clone()
	if err := executionplan.ValidateInstanceRestoreArtifact(owned.PointID,
		owned.Object, owned.ExpectedEvidence, owned.Encryption, owned.Archive, owned.Staging); err != nil {
		return nil, err
	}
	format, archive, err := executionplan.BackupInstanceArchiveForObject(owned.Archive)
	if err != nil {
		return nil, err
	}
	keyEra := owned.Encryption.GetKeyEra()
	artifact := backupobject.Artifact{
		Key:                 owned.Object.GetObjectKey(),
		EnvironmentID:       owned.EnvironmentID,
		SourceID:            owned.SourceID,
		RecoveryPointID:     owned.PointID,
		SourceFormat:        format,
		Encryption:          backupobject.EncryptionAge,
		KeyEra:              &keyEra,
		SourceServerVersion: archive.SourceServerVersion,
		BackupToolVersion:   archive.BackupToolVersion,
		Instance:            archive,
		Evidence: backupobject.Evidence{
			SourceSizeBytes: owned.ExpectedEvidence.GetSourceSizeBytes(),
			StoredSizeBytes: owned.ExpectedEvidence.GetStoredSizeBytes(),
		},
	}
	copy(artifact.Evidence.SourceSHA256[:], owned.ExpectedEvidence.GetSourceSha256())
	copy(artifact.Evidence.StoredSHA256[:], owned.ExpectedEvidence.GetStoredSha256())
	if artifact.ExpectedKey(owned.Object.GetConnector().GetPrefix()) != artifact.Key {
		return nil, invalidRestore()
	}
	discriminator, err := discriminatorFromWire(owned.Object)
	if err != nil {
		return nil, err
	}
	object := backupobject.Object{Artifact: artifact, Discriminator: discriminator}
	if err := object.Validate(); err != nil {
		return nil, err
	}
	return &RestoreAuthority{instance: &owned, object: object}, nil
}

// InstanceSelection returns an owned copy for instance archive verification.
func (authority *RestoreAuthority) InstanceSelection() (InstanceRestoreSelection, bool) {
	if authority == nil || authority.instance == nil {
		return InstanceRestoreSelection{}, false
	}
	return authority.instance.clone(), true
}

func (selection InstanceRestoreSelection) clone() InstanceRestoreSelection {
	selection.Object = proto.CloneOf(selection.Object)
	selection.ExpectedEvidence = proto.CloneOf(selection.ExpectedEvidence)
	selection.Encryption = proto.CloneOf(selection.Encryption)
	selection.Archive = proto.CloneOf(selection.Archive)
	selection.Staging = proto.CloneOf(selection.Staging)
	return selection
}
