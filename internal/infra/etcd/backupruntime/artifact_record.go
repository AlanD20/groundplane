package backupruntime

import (
	"encoding/hex"

	"github.com/AlanD20/groundplane/internal/common/backupformat"
	"github.com/AlanD20/groundplane/internal/common/backupobject"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/s3connector"
	"github.com/AlanD20/groundplane/internal/infra/etcd/recordcodec"
)

type BackupArtifactEvidence struct {
	SourceSizeBytes uint64 `json:"source_size_bytes"`
	SourceSHA256    string `json:"source_sha256"`
	StoredSizeBytes uint64 `json:"stored_size_bytes"`
	StoredSHA256    string `json:"stored_sha256"`
}

// BackupObjectTarget retains the frozen locator even when Put's outcome is
// unknown. It has no discriminator and cannot authorize exact object deletion.
type BackupObjectTarget struct {
	ConnectorID        string `json:"connector_id"`
	ConnectorPrefix    string `json:"connector_prefix,omitempty"`
	ConnectorEndpoint  string `json:"connector_endpoint"`
	ConnectorBucket    string `json:"connector_bucket"`
	ConnectorRegion    string `json:"connector_region"`
	ConnectorPathStyle bool   `json:"connector_path_style"`
	ObjectKey          string `json:"object_key"`
}

type BackupObjectDiscriminator struct {
	Kind  backupobject.DiscriminatorKind `json:"kind"`
	Value string                         `json:"value"`
}

type BackupObjectIdentity struct {
	Target        BackupObjectTarget        `json:"target"`
	Discriminator BackupObjectDiscriminator `json:"discriminator"`
}

type BackupUploadOutcomeKind string

const (
	BackupUploadPrepared BackupUploadOutcomeKind = "prepared"
	BackupUploadReturned BackupUploadOutcomeKind = "returned"
	BackupUploadUnknown  BackupUploadOutcomeKind = "unknown"
)

// Kind is a closed union. Only returned carries an immutable provider object;
// prepared and unknown carry the same sealed target and never guess identity.
type BackupUploadOutcome struct {
	Kind           BackupUploadOutcomeKind `json:"kind"`
	Target         BackupObjectTarget      `json:"target"`
	ReturnedObject BackupObjectIdentity    `json:"returned_object,omitempty"`
}

func validBackupObjectTarget(value BackupObjectTarget) bool {
	return recordcodec.ValidateID(ids.KindConnector, value.ConnectorID) == nil &&
		s3connector.ValidEndpoint(value.ConnectorEndpoint) && s3connector.ValidBucket(value.ConnectorBucket) &&
		s3connector.ValidRegion(
			value.ConnectorRegion,
		) && s3connector.ValidPrefix(value.ConnectorPrefix) && value.ObjectKey != ""
}

func validBackupObjectIdentity(value BackupObjectIdentity) bool {
	return validBackupObjectTarget(value.Target) && (backupobject.Discriminator{
		Kind: value.Discriminator.Kind, Value: value.Discriminator.Value,
	}).Validate() == nil
}

func validBackupUploadOutcome(value BackupUploadOutcome) bool {
	if !validBackupObjectTarget(value.Target) {
		return false
	}
	switch value.Kind {
	case BackupUploadPrepared, BackupUploadUnknown:
		return value.ReturnedObject == (BackupObjectIdentity{})
	case BackupUploadReturned:
		return validBackupObjectIdentity(value.ReturnedObject) && value.ReturnedObject.Target == value.Target
	default:
		return false
	}
}

func validBackupArtifactForTarget(value BackupArtifactEvidence, target BackupRecoveryPointTargetSnapshot,
	postgres BackupPostgresArchiveEvidence, mysql BackupMySQLArchiveEvidence, instance BackupInstanceArchiveEvidence,
) bool {
	_, err := backupArtifactForTarget(value, target, postgres, mysql, instance)
	return err == nil
}

// BackupRunSourceObjectArtifact reconstructs the exact object metadata from
// the sealed source and prepared archive before an object has been selected.
func BackupRunSourceObjectArtifact(
	run BackupRunRecord,
	source BackupRunSourceAttemptRecord,
) (backupobject.Artifact, error) {
	return backupArtifactForTarget(source.Evidence, backupSourceTarget(run, source),
		source.PostgresArchive, source.MySQLArchive, source.InstanceArchive)
}

// BackupObjectArtifact preserves the same metadata for verified points and
// orphaned uploads. It does not select or substitute a provider object.
func BackupObjectArtifact(point BackupRecoveryPointSnapshot) (backupobject.Artifact, error) {
	if err := ValidateBackupRecoveryPointTargetSnapshot(point.BackupRecoveryPointTargetSnapshot); err != nil {
		return backupobject.Artifact{}, err
	}
	if err := validateInstancePointIdentity(point.SourceKind, point.Instance); err != nil {
		return backupobject.Artifact{}, err
	}
	return backupArtifactForTarget(point.Evidence, point.BackupRecoveryPointTargetSnapshot,
		point.PostgresArchive, point.MySQLArchive, point.InstanceArchive)
}

func backupArtifactForTarget(value BackupArtifactEvidence, target BackupRecoveryPointTargetSnapshot,
	postgres BackupPostgresArchiveEvidence, mysql BackupMySQLArchiveEvidence, instance BackupInstanceArchiveEvidence,
) (backupobject.Artifact, error) {
	if !validBackupArtifact(value) {
		return backupobject.Artifact{}, invalidBackupRuntimeRecord("backup artifact byte evidence is invalid")
	}
	artifact := backupobject.Artifact{
		Key: target.ObjectKey, EnvironmentID: target.EnvironmentID, SourceID: target.SourceID, RecoveryPointID: target.ID,
		SourceFormat: backupobject.SourceFormat(
			target.SourceFormat,
		), Encryption: backupobject.Encryption(target.Encryption),
		Evidence: backupobject.Evidence{SourceSizeBytes: value.SourceSizeBytes, StoredSizeBytes: value.StoredSizeBytes},
		Instance: instance,
	}
	switch target.SourceFormat {
	case BackupRuntimeFormatPostgres:
		if postgres.Validate() != nil || mysql != (BackupMySQLArchiveEvidence{}) {
			return backupobject.Artifact{}, invalidBackupRuntimeRecord(
				"PostgreSQL backup artifact archive evidence is invalid",
			)
		}
		artifact.SourceServerVersion, artifact.BackupToolVersion = postgres.SourceServerVersion, postgres.BackupToolVersion
	case BackupRuntimeFormatMySQL:
		if mysql.Validate() != nil || postgres != (BackupPostgresArchiveEvidence{}) {
			return backupobject.Artifact{}, invalidBackupRuntimeRecord(
				"MySQL backup artifact archive evidence is invalid",
			)
		}
		artifact.SourceServerVersion, artifact.BackupToolVersion = mysql.SourceServerVersion, mysql.BackupToolVersion
	case BackupRuntimeFormatPostgresInstance, BackupRuntimeFormatMySQLInstance:
		if postgres != (BackupPostgresArchiveEvidence{}) || mysql != (BackupMySQLArchiveEvidence{}) {
			return backupobject.Artifact{}, invalidBackupRuntimeRecord(
				"instance backup artifact archive evidence is invalid",
			)
		}
		artifact.SourceServerVersion, artifact.BackupToolVersion = instance.SourceServerVersion, instance.BackupToolVersion
	default:
		if postgres != (BackupPostgresArchiveEvidence{}) || mysql != (BackupMySQLArchiveEvidence{}) {
			return backupobject.Artifact{}, invalidBackupRuntimeRecord(
				"backup artifact carries unexpected database archive evidence",
			)
		}
	}
	if target.Encryption == BackupRuntimeEncryptionAge {
		if target.KeyEra <= 0 {
			return backupobject.Artifact{}, invalidBackupRuntimeRecord("backup artifact key era is invalid")
		}
		era := uint64(target.KeyEra)
		artifact.KeyEra = &era
		stored, err := backupformat.AgeStoredSize(value.SourceSizeBytes)
		if err != nil || stored != value.StoredSizeBytes {
			return backupobject.Artifact{}, invalidBackupRuntimeRecord("backup artifact age size evidence is invalid")
		}
	}
	if _, err := hex.Decode(artifact.Evidence.SourceSHA256[:], []byte(value.SourceSHA256)); err != nil {
		return backupobject.Artifact{}, invalidBackupRuntimeRecord("backup artifact plaintext digest is invalid")
	}
	if _, err := hex.Decode(artifact.Evidence.StoredSHA256[:], []byte(value.StoredSHA256)); err != nil {
		return backupobject.Artifact{}, invalidBackupRuntimeRecord("backup artifact stored digest is invalid")
	}
	if err := artifact.Validate(); err != nil {
		return backupobject.Artifact{}, err
	}
	return artifact, nil
}

func backupSourceTarget(run BackupRunRecord, source BackupRunSourceAttemptRecord) BackupRecoveryPointTargetSnapshot {
	return BackupRecoveryPointTargetSnapshot{
		ID: source.RecoveryPointID, EnvironmentID: run.EnvironmentID, SourceID: source.SourceID, SourceKind: source.Kind,
		TargetID: source.TargetID, ConnectorID: run.ConnectorID, ConnectorPrefix: run.ConnectorPrefix,
		ConnectorEndpoint: run.ConnectorEndpoint, ConnectorBucket: run.ConnectorBucket, ConnectorRegion: run.ConnectorRegion,
		ConnectorPathStyle: run.ConnectorPathStyle, ObjectKey: source.ObjectKey, SourceFormat: source.Format,
		Encryption: run.Encryption, KeyEra: run.KeyEra, Recipient: run.Recipient, CreatedAt: source.RecoveryPointCreatedAt,
	}
}

func validBackupSourceArtifactState(state BackupSourceAttemptState, phase BackupSourceAttemptPhase,
	evidence BackupArtifactEvidence, upload BackupUploadOutcome, object BackupObjectIdentity,
) bool {
	if evidence == (BackupArtifactEvidence{}) {
		return !SourceAttemptRequiresArtifact(state, phase) && upload == (BackupUploadOutcome{}) &&
			object == (BackupObjectIdentity{})
	}
	if sourceAttemptForbidsArtifact(state) || !validBackupArtifact(evidence) || !validBackupUploadOutcome(upload) {
		return false
	}
	switch phase {
	case BackupSourcePhaseStaging, BackupSourcePhaseUpload:
		return upload.Kind == BackupUploadPrepared && object == (BackupObjectIdentity{})
	case BackupSourcePhaseHeadVerification:
		return upload.Kind != BackupUploadPrepared && object == (BackupObjectIdentity{})
	case BackupSourcePhasePointCommit, BackupSourcePhaseRetention, BackupSourcePhaseCleanup:
		return upload.Kind != BackupUploadPrepared && validBackupObjectIdentity(object) &&
			object.Target == upload.Target &&
			(upload.Kind != BackupUploadReturned || object == upload.ReturnedObject)
	default:
		return false
	}
}
