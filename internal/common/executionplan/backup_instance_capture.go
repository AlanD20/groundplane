package executionplan

import (
	"bytes"
	"encoding/hex"
	"regexp"
	"strings"

	"github.com/AlanD20/groundplane/internal/common/adapterprocedure"
	"github.com/AlanD20/groundplane/internal/common/backupformat"
	"github.com/AlanD20/groundplane/internal/common/backupobject"
	"github.com/AlanD20/groundplane/internal/common/backupsecret"
	"github.com/AlanD20/groundplane/internal/common/imageref"
	"github.com/AlanD20/groundplane/internal/common/postgres16protocol"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

var (
	backupInstanceVolumeName   = regexp.MustCompile(`^[a-zA-Z0-9][a-zA-Z0-9_.-]{1,199}$`)
	backupInstanceMySQLAccount = regexp.MustCompile(`^[a-zA-Z0-9_]{1,32}$`)
	backupInstanceMySQLUUID    = regexp.MustCompile(`^[0-9a-f]{8}(-[0-9a-f]{4}){3}-[0-9a-f]{12}$`)
)

func validBackupInstanceCaptureAuthority(
	instance *agentpb.BackupInstanceCaptureAuthority,
	logicalServiceID string,
) bool {
	if instance == nil || instance.AdapterContractVersion != backupobject.InstanceAdapterContractVersion ||
		!backupCheckpointRevision(
			instance.Runtime,
		) || !backupInstanceVolumeName.MatchString(instance.DockerDataVolumeName) ||
		!validBackupInstanceStaging(instance.Staging) {
		return false
	}
	switch adapter := instance.Adapter.(type) {
	case *agentpb.BackupInstanceCaptureAuthority_Postgres:
		if adapter == nil || adapter.Postgres == nil ||
			!backupInstanceVolumeName.MatchString(adapter.Postgres.DockerSocketVolumeName) ||
			adapter.Postgres.DockerSocketVolumeName == instance.DockerDataVolumeName ||
			adapter.Postgres.ManagedPrimary != nil &&
				!adapterprocedure.ValidManagedPostgresPrimary(adapter.Postgres.ManagedPrimary, logicalServiceID) {
			return false
		}
		_, err := postgres16protocol.DecodeManagedReleaseIndex(adapter.Postgres.ManagedReleaseIndex)
		return err == nil
	case *agentpb.BackupInstanceCaptureAuthority_Mysql:
		return adapter != nil && validBackupMySQLInstanceAuthority(adapter.Mysql)
	default:
		return false
	}
}

func validBackupInstanceStaging(staging *agentpb.BackupInstanceStagingAuthority) bool {
	return staging != nil && staging.MaxTreeBytes > 0 && staging.MaxTreeBytes < staging.MaxPlaintextBytes &&
		staging.MaxPlaintextBytes <= backupformat.MaxAgeSourceBytes && staging.MaxEntries > 0 &&
		staging.MaxEntries <= backupobject.MaximumInstanceEntries
}

func validBackupMySQLInstanceAuthority(mysql *agentpb.BackupMySQLInstanceCaptureAuthority) bool {
	if mysql == nil || !imageref.IsDigestPinned(mysql.ToolImageReference) ||
		!backupCheckpointDigest(mysql.ToolLocalImageIdSha256) ||
		!backupInstanceMySQLAccount.MatchString(mysql.BackupAccount) ||
		mysql.PasswordSlotId != backupsecret.MySQLInstanceBackupPasswordSlotID ||
		!backupCheckpointRevision(mysql.PasswordSlot) || len(mysql.ExcludedAccounts) > 64 {
		return false
	}
	previous := ""
	for _, account := range mysql.ExcludedAccounts {
		if !backupInstanceMySQLAccount.MatchString(account) || account == mysql.BackupAccount || account <= previous {
			return false
		}
		previous = account
	}
	return true
}

// ValidateBackupInstanceArchiveEvidence checks the engine-specific receipt shape.
// The capture comparison separately verifies the real archive size and bounds.
func ValidateBackupInstanceArchiveEvidence(value *agentpb.BackupInstanceArchiveEvidence) error {
	_, _, err := BackupInstanceArchiveForObject(value)
	return err
}

// BackupInstanceArchiveForObject converts a wire receipt to the provider-neutral
// metadata used by upload and verification.
func BackupInstanceArchiveForObject(value *agentpb.BackupInstanceArchiveEvidence) (
	backupobject.SourceFormat, backupobject.InstanceArchiveEvidence, error,
) {
	if value == nil || RejectUnknown(value) != nil || value.TreeSizeBytes >= backupformat.MaxAgeSourceBytes {
		return "", backupobject.InstanceArchiveEvidence{}, invalidBackupCheckpoint(
			"instance archive evidence is invalid",
		)
	}
	format := backupInstanceArchiveSourceFormat(value.Format)
	evidence := backupobject.InstanceArchiveEvidence{
		AdapterContractVersion: value.AdapterContractVersion,
		SourceServerVersion:    value.SourceServerVersion, BackupToolVersion: value.BackupToolVersion,
		CatalogInventorySHA256: hex.EncodeToString(value.CatalogInventorySha256),
		ContentManifestSHA256:  hex.EncodeToString(value.ContentManifestSha256),
		FullTreeSHA256:         hex.EncodeToString(value.FullTreeSha256),
		EntryCount:             value.EntryCount, TreeSizeBytes: value.TreeSizeBytes,
	}
	if err := evidence.Validate(format, value.TreeSizeBytes); err != nil {
		return "", backupobject.InstanceArchiveEvidence{}, err
	}
	return format, evidence, nil
}

func backupInstanceArchiveSourceFormat(format agentpb.BackupInstanceArchiveFormat) backupobject.SourceFormat {
	switch format {
	case agentpb.BackupInstanceArchiveFormat_BACKUP_INSTANCE_ARCHIVE_FORMAT_POSTGRES_BASE_BACKUP_V1:
		return backupobject.SourceFormatPostgresInstance
	case agentpb.BackupInstanceArchiveFormat_BACKUP_INSTANCE_ARCHIVE_FORMAT_MYSQL_SHELL_DUMP_V1:
		return backupobject.SourceFormatMySQLInstance
	default:
		return ""
	}
}

func validBackupCheckpointInstanceArchive(
	value *agentpb.BackupInstanceArchiveEvidence,
	evidence *agentpb.BackupArtifactEvidence,
) bool {
	if ValidateBackupInstanceArchiveEvidence(value) != nil || evidence == nil ||
		value.TreeSizeBytes >= evidence.SourceSizeBytes ||
		bytes.Equal(evidence.SourceSha256, evidence.StoredSha256) {
		return false
	}
	stored, err := backupformat.AgeStoredSize(evidence.SourceSizeBytes)
	return err == nil && evidence.StoredSizeBytes == stored
}

// BackupInstancePreparedMatchesCapture checks the archive against the captured
// engine and staging ceilings before the Agent or Controller uses its metadata.
func BackupInstancePreparedMatchesCapture(
	prepared *agentpb.BackupArtifactPrepared,
	capture *agentpb.BackupCaptureAuthority,
) bool {
	instance, archive := capture.GetInstance(), prepared.GetInstance()
	if instance == nil || !validBackupCheckpointInstanceArchive(archive, prepared.GetEvidence()) ||
		archive.AdapterContractVersion != instance.AdapterContractVersion || archive.TreeSizeBytes > instance.Staging.MaxTreeBytes ||
		archive.EntryCount > instance.Staging.MaxEntries || prepared.Evidence.SourceSizeBytes > instance.Staging.MaxPlaintextBytes {
		return false
	}
	format := backupInstanceArchiveSourceFormat(archive.Format)
	return instance.GetPostgres() != nil && format == backupobject.SourceFormatPostgresInstance ||
		instance.GetMysql() != nil && format == backupobject.SourceFormatMySQLInstance
}

func validBackupInstanceObservation(value *agentpb.BackupInstanceContainerObserved) bool {
	if value == nil || !backupCheckpointServiceID(value.ServiceId) ||
		!backupCheckpointHexID(value.DatabaseContainerId) ||
		value.DatabaseStartedAt == nil ||
		value.DatabaseStartedAt.CheckValid() != nil ||
		value.DatabaseStartedAt.Seconds <= 0 ||
		!backupCheckpointDigest(value.DatabaseImageIdSha256) ||
		value.ObservedLabelCount == 0 ||
		value.ObservedLabelCount > 128 ||
		!backupCheckpointDigest(value.ObservedLabelsSha256) ||
		!backupInstanceVolumeName.MatchString(value.DockerDataVolumeName) {
		return false
	}
	if value.DockerSocketVolumeName != "" {
		return value.MysqlServerUuid == "" && value.DockerSocketVolumeName != value.DockerDataVolumeName &&
			backupInstanceVolumeName.MatchString(value.DockerSocketVolumeName)
	}
	return backupInstanceMySQLUUID.MatchString(value.MysqlServerUuid)
}

func backupInstanceObservationMatches(
	value *agentpb.BackupInstanceContainerObserved,
	step *agentpb.BackupStepAuthority,
) bool {
	capture := step.GetCapture()
	instance := capture.GetInstance()
	if instance == nil || !validBackupInstanceObservation(value) || value.ServiceId != capture.Resource.ResourceId ||
		value.DockerDataVolumeName != instance.DockerDataVolumeName {
		return false
	}
	postgres := instance.GetPostgres()
	if primary := postgres.GetManagedPrimary(); primary != nil &&
		(primary.ContainerId != value.DatabaseContainerId || !proto.Equal(primary.StartedAt, value.DatabaseStartedAt) ||
			primary.ImageId != "sha256:"+hex.EncodeToString(value.DatabaseImageIdSha256)) {
		return false
	}
	return value.DockerSocketVolumeName == postgres.GetDockerSocketVolumeName()
}

func backupInstanceObservationMatchesService(
	value *agentpb.BackupInstanceContainerObserved,
	scope *agentpb.BackupPlanScope,
) bool {
	fact := backupScopeServiceFact(scope, value.GetServiceId())
	return fact != nil && fact.RequiredLabelCount == value.ObservedLabelCount &&
		bytes.Equal(fact.RequiredLabelsSha256, value.ObservedLabelsSha256) &&
		bytes.Equal(fact.LocalImageIdSha256, value.DatabaseImageIdSha256)
}

func validBackupInstanceStart(value *agentpb.BackupInstanceCaptureStart) bool {
	return value != nil && backupCheckpointPoint(value.PointId) && backupCheckpointHexID(value.ToolContainerId) &&
		backupInstanceVolumeName.MatchString(value.DockerStagingVolumeName)
}

func backupInstanceStartMatches(
	value *agentpb.BackupInstanceCaptureStart,
	observed *agentpb.BackupInstanceContainerObserved,
	step *agentpb.BackupStepAuthority,
) bool {
	capture := step.GetCapture()
	if capture.GetInstance() == nil || !validBackupInstanceStart(value) || value.PointId != capture.PointId ||
		observed == nil {
		return false
	}
	return value.ToolContainerId != observed.DatabaseContainerId &&
		!strings.EqualFold(value.DockerStagingVolumeName, observed.DockerDataVolumeName) &&
		!strings.EqualFold(value.DockerStagingVolumeName, observed.DockerSocketVolumeName)
}

func validBackupInstanceCaptureHistory(state *agentpb.BackupCaptureResume, step *agentpb.BackupStepAuthority) bool {
	if step.GetCapture().GetInstance() == nil {
		return state.InstanceObserved == nil && state.InstanceStart == nil
	}
	sequence := state.CheckpointSequence
	if sequence == 0 {
		return state.InstanceObserved == nil && state.InstanceStart == nil
	}
	if !backupInstanceObservationMatches(state.InstanceObserved, step) {
		return false
	}
	if sequence == 1 {
		return state.InstanceStart == nil && state.GetInstanceContainerObservedCheckpoint() != nil
	}
	if !backupInstanceStartMatches(state.InstanceStart, state.InstanceObserved, step) {
		return false
	}
	switch sequence {
	case 2:
		return state.GetInstanceCaptureStartCheckpoint() != nil
	case 3:
		return state.GetArtifactPrepared() != nil
	case 4:
		return state.GetUploadCompleted() != nil
	case 5:
		return state.GetUploadVerified() != nil
	case 6:
		return state.GetSourceCleanupCompleted() != nil
	default:
		return false
	}
}

func advanceBackupInstanceCapture(next, current *agentpb.BackupCaptureResume, step *agentpb.BackupStepAuthority,
	report *agentpb.BackupWorkCheckpointRequest, services []*agentpb.BackupServiceFact,
) error {
	scope := &agentpb.BackupPlanScope{Services: services}
	if current.InstanceObserved != nil && !backupInstanceObservationMatchesService(current.InstanceObserved, scope) {
		return backupResumeHistoryInvalid()
	}
	switch {
	case report.GetInstanceContainerObserved() != nil:
		value := report.GetInstanceContainerObserved()
		if current.CheckpointSequence != 0 || !backupInstanceObservationMatches(value, step) ||
			!backupInstanceObservationMatchesService(value, scope) {
			return backupResumeHistoryInvalid()
		}
		next.InstanceObserved = proto.CloneOf(value)
		next.Checkpoint = &agentpb.BackupCaptureResume_InstanceContainerObservedCheckpoint{
			InstanceContainerObservedCheckpoint: value,
		}
	case report.GetInstanceCaptureStart() != nil:
		value := report.GetInstanceCaptureStart()
		if current.CheckpointSequence != 1 || !backupInstanceStartMatches(value, current.InstanceObserved, step) {
			return backupResumeHistoryInvalid()
		}
		next.InstanceStart = proto.CloneOf(value)
		next.Checkpoint = &agentpb.BackupCaptureResume_InstanceCaptureStartCheckpoint{
			InstanceCaptureStartCheckpoint: value,
		}
	case report.GetArtifactPrepared() != nil:
		value := report.GetArtifactPrepared()
		if current.CheckpointSequence != 2 || value.PointId != step.GetCapture().PointId ||
			!BackupInstancePreparedMatchesCapture(value, step.GetCapture()) {
			return backupResumeHistoryInvalid()
		}
		next.PreparedArtifact = proto.CloneOf(value)
		next.Phase = agentpb.BackupCapturePhase_BACKUP_CAPTURE_PHASE_ARTIFACT_PREPARED
		next.Checkpoint = &agentpb.BackupCaptureResume_ArtifactPrepared{ArtifactPrepared: value}
	default:
		return advanceBackupCapturedObject(next, current, step, report)
	}
	return nil
}
