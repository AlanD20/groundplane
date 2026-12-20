package backupruntime

import (
	"filippo.io/age"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/mysql84protocol"
	"github.com/AlanD20/groundplane/internal/common/postgres16protocol"
	"github.com/AlanD20/groundplane/internal/common/postgresidentity"
	"github.com/AlanD20/groundplane/internal/infra/etcd/recordcodec"
	"github.com/oklog/ulid/v2"
	"path"
	"strings"
	"time"
	"unicode/utf8"
)

func validateBackupPostgresSnapshot(snapshot BackupPostgresSourceSnapshot) error {
	if _, err := postgres16protocol.DecodeManagedReleaseIndex([]byte(snapshot.ManagedReleaseIndex)); err != nil {
		return invalidBackupRuntimeRecord("postgres source release authority is invalid")
	}
	if _, err := snapshot.ManagedCommandPrimary(); err != nil {
		return err
	}
	if recordcodec.ValidateID(ids.KindEnvironment, snapshot.ConsumerEnvironmentID) != nil ||
		recordcodec.ValidateID(
			ids.KindAttach,
			snapshot.AttachID,
		) != nil || snapshot.AttachRevision <= 0 ||
		recordcodec.ValidateID(ids.KindProject, snapshot.BackingProjectID) != nil ||
		snapshot.BackingProjectRevision <= 0 ||
		recordcodec.ValidateID(ids.KindEnvironment, snapshot.BackingEnvironmentID) != nil ||
		snapshot.BackingEnvironmentRevision <= 0 ||
		recordcodec.ValidateID(ids.KindService, snapshot.BackingServiceID) != nil ||
		recordcodec.ValidateID(ids.KindService, snapshot.ConsumerServiceID) != nil ||
		snapshot.BackingServiceRevision <= 0 || snapshot.AttachFactsRevision <= 0 ||
		!postgresidentity.ValidGenerated(snapshot.Database) || !postgresidentity.ValidGenerated(snapshot.Role) {
		return invalidBackupRuntimeRecord("postgres source snapshot is invalid")
	}
	return nil
}

func validateBackupMySQLSnapshot(snapshot BackupMySQLSourceSnapshot) error {
	if snapshot.AdapterVersion != "8.4" ||
		recordcodec.ValidateID(ids.KindEnvironment, snapshot.ConsumerEnvironmentID) != nil ||
		recordcodec.ValidateID(ids.KindAttach, snapshot.AttachID) != nil || snapshot.AttachRevision <= 0 ||
		recordcodec.ValidateID(
			ids.KindProject,
			snapshot.BackingProjectID,
		) != nil || snapshot.BackingProjectRevision <= 0 ||
		recordcodec.ValidateID(
			ids.KindEnvironment,
			snapshot.BackingEnvironmentID,
		) != nil || snapshot.BackingEnvironmentRevision <= 0 ||
		recordcodec.ValidateID(ids.KindService, snapshot.BackingServiceID) != nil ||
		recordcodec.ValidateID(
			ids.KindService,
			snapshot.ConsumerServiceID,
		) != nil || snapshot.BackingServiceRevision <= 0 ||
		snapshot.AttachFactsRevision <= 0 || !mysql84protocol.ValidGeneratedIdentity(snapshot.Database) ||
		!mysql84protocol.ValidGeneratedIdentity(snapshot.Role) {
		return invalidBackupRuntimeRecord("MySQL source snapshot is invalid")
	}
	return nil
}

func validateBackupVolumeSnapshot(snapshot BackupVolumeSourceSnapshot) error {
	if recordcodec.ValidateID(ids.KindEnvironment, snapshot.EnvironmentID) != nil ||
		recordcodec.ValidateID(ids.KindVolume, snapshot.VolumeID) != nil ||
		recordcodec.ValidateID(ids.KindTask, snapshot.DesiredRevisionID) != nil ||
		snapshot.EnvironmentRevision <= 0 || snapshot.HeadRevision <= 0 ||
		!recordcodec.ValidSHA256(snapshot.HeadSHA256) || snapshot.ProjectionRoot <= 0 ||
		!recordcodec.ValidSHA256(snapshot.DependencyDigest) || snapshot.RenderGeneration == 0 ||
		snapshot.ComposeVolumeKey == "" || snapshot.DockerVolumeName != "gp_vol_"+strings.ToLower(snapshot.VolumeID) ||
		snapshot.AuthorizedVolumeDir == "" {
		return invalidBackupRuntimeRecord("volume source snapshot is invalid")
	}
	hasArtifactAuthority := snapshot.ArtifactID != "" || snapshot.ArtifactDigest != "" || snapshot.ArtifactRevision != 0
	if hasArtifactAuthority && (recordcodec.ValidateID(ids.KindConfig, snapshot.ArtifactID) != nil ||
		!recordcodec.ValidSHA256(snapshot.ArtifactDigest) || snapshot.ArtifactRevision <= 0) {
		return invalidBackupRuntimeRecord("volume artifact authority is incomplete")
	}
	previousID := ""
	for _, service := range snapshot.Services {
		if recordcodec.ValidateID(ids.KindService, service.ServiceID) != nil ||
			service.ServiceRevision < 0 ||
			!validBackupServiceRuntimeIntent(service.PriorIntent) ||
			(previousID != "" && service.ServiceID <= previousID) {
			return invalidBackupRuntimeRecord("volume service snapshots are invalid")
		}
		if service.ComposeKey == "" || len(service.MountPaths) == 0 {
			return invalidBackupRuntimeRecord("volume service projection is incomplete")
		}
		previousID = service.ServiceID
	}
	return nil
}

func validateBackupSourceIdentity(
	kind BackupRuntimeSourceKind,
	targetID string,
	format BackupRuntimeFormat,
) error {
	switch kind {
	case BackupRuntimeSourceAttach:
		if recordcodec.ValidateID(ids.KindAttach, targetID) != nil ||
			(format != BackupRuntimeFormatPostgres && format != BackupRuntimeFormatMySQL) {
			return invalidBackupRuntimeRecord("database backup source identity is invalid")
		}
	case BackupRuntimeSourceVolume:
		if recordcodec.ValidateID(ids.KindVolume, targetID) != nil ||
			format != BackupRuntimeFormatVolume {
			return invalidBackupRuntimeRecord("volume backup source identity is invalid")
		}
	case BackupRuntimeSourceConfig:
		if recordcodec.ValidateID(ids.KindEnvironment, targetID) != nil ||
			format != BackupRuntimeFormatConfig {
			return invalidBackupRuntimeRecord("config backup source identity is invalid")
		}
	case BackupRuntimeSourceInstance:
		if recordcodec.ValidateID(ids.KindService, targetID) != nil ||
			(format != BackupRuntimeFormatPostgresInstance && format != BackupRuntimeFormatMySQLInstance) {
			return invalidBackupRuntimeRecord("instance backup source identity is invalid")
		}
	default:
		return invalidBackupRuntimeRecord("backup source kind is invalid")
	}
	return nil
}

func validateBackupRuntimeEncryption(
	encryption BackupRuntimeEncryption,
	keyRecordRevision int64,
	keyValueRevision int64,
	keyEra int,
	recipient string,
) error {
	switch encryption {
	case BackupRuntimeEncryptionAge:
		if keyRecordRevision <= 0 || keyValueRevision <= 0 || keyEra <= 0 ||
			!validBackupRecipient(recipient) {
			return invalidBackupRuntimeRecord("age backup encryption evidence is invalid")
		}
	case BackupRuntimeEncryptionNone:
		if keyRecordRevision != 0 || keyValueRevision != 0 || keyEra != 0 || recipient != "" {
			return invalidBackupRuntimeRecord("unencrypted backup cannot carry age key evidence")
		}
	default:
		return invalidBackupRuntimeRecord("backup encryption is invalid")
	}
	return nil
}

func validBackupRecipient(value string) bool {
	recipient, err := age.ParseX25519Recipient(value)
	return err == nil && recipient.String() == value
}

func validBackupObjectKey(
	value string,
	environmentID string,
	sourceID string,
	connectorPrefix string,
	recoveryPointID string,
) bool {
	if value == "" || len(value) > maximumBackupObjectKeyBytes || !utf8.ValidString(value) ||
		strings.ContainsRune(
			value,
			'\x00',
		) || strings.Contains(value, `\`) || strings.HasPrefix(value, "/") ||
		path.Clean(value) != value {
		return false
	}
	if connectorPrefix != "" && (!utf8.ValidString(connectorPrefix) ||
		strings.HasPrefix(connectorPrefix, "/") || !strings.HasSuffix(connectorPrefix, "/") ||
		strings.ContainsRune(connectorPrefix, '\x00') || strings.Contains(connectorPrefix, `\`) ||
		path.Clean(strings.TrimSuffix(connectorPrefix, "/")) != strings.TrimSuffix(connectorPrefix, "/")) {
		return false
	}
	suffix := environmentID + "/" + sourceID + "/" + recoveryPointID + "/artifact.bin"
	return value == connectorPrefix+suffix
}

func recoveryPointIDMatchesInstant(recoveryPointID string, instant time.Time) bool {
	if recordcodec.ValidateID(ids.KindRecoveryPoint, recoveryPointID) != nil ||
		!ValidBackupRuntimeInstant(instant) || instant.Nanosecond()%int(time.Millisecond) != 0 {
		return false
	}
	parsed, err := ulid.ParseStrict(strings.TrimPrefix(recoveryPointID, string(ids.KindRecoveryPoint)+"_"))
	if err != nil {
		return false
	}
	return time.UnixMilli(int64(parsed.Time())).UTC().Equal(instant)
}
