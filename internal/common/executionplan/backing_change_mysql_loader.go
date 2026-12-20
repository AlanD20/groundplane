package executionplan

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"strings"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingcatalog"
	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/mysql84protocol"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

// MySQLLoaderObservation authorizes one isolated loader start. It records
// the stage inode reported by the authenticated Agent and never contains a
// credential, imported SQL, or a claim that the restore already succeeded.
type MySQLLoaderObservation struct {
	ContainerID         string `json:"container_id"`
	StartedAtUnixNano   int64  `json:"started_at_unix_nano"`
	ServerUUID          string `json:"server_uuid"`
	ServerVersion       string `json:"server_version"`
	StageVolumeName     string `json:"stage_volume_name"`
	StageDevice         uint64 `json:"stage_device"`
	StageInode          uint64 `json:"stage_inode"`
	ArtifactSHA256      string `json:"artifact_sha256"`
	ArchiveTreeSHA256   string `json:"archive_tree_sha256"`
	HelperID            string `json:"helper_id"`
	HelperRequestSHA256 string `json:"helper_request_sha256"`
}

// ValidateMySQLLoaderObservation reconstructs the exact boot and loader
// digests using the same closed request types as the Agent and Docker. The
// repository separately verifies the retained launch and effect grant at its
// fixed revision and compares the stage identity on every replay.
func ValidateMySQLLoaderObservation(observed MySQLLoaderObservation, launch *agentpb.BackingChangeCandidateLaunch,
	attempt workexecution.Attempt, plan backingchange.Plan, artifact *agentpb.BackupInstanceRestoreArtifact,
	runtime *agentpb.BackingInstanceRuntime, observedAt time.Time,
) error {
	boot := launch.GetMysql()
	archive := artifact.GetArchive()
	startedAt := time.Unix(0, observed.StartedAtUnixNano).UTC()
	if boot == nil || RejectUnknown(launch) != nil || plan.Operation != backingchange.RestoreInstance ||
		attempt.Validate() != nil || attempt.Direction != workexecution.Forward || attempt.Executor.Executor != workexecution.Agent ||
		attempt.StartedAt == nil || attempt.FinishedAt != nil || !observedAt.Before(attempt.Deadline) ||
		observed.StartedAtUnixNano <= 0 || startedAt.Before(*attempt.StartedAt) || startedAt.After(observedAt) ||
		!mysql84protocol.ValidInstanceUUID(
			observed.ServerUUID,
		) || strings.TrimSpace(observed.ServerVersion) != observed.ServerVersion ||
		mysql84protocol.ValidateObservedServerVersion(observed.ServerVersion) != nil ||
		observed.ContainerID != launch.GetContainerId() || !backupCheckpointHexID(observed.ContainerID) ||
		!backupCheckpointHexID(observed.HelperID) || observed.HelperID == observed.ContainerID ||
		observed.HelperID == strings.Repeat("0", 2*sha256.Size) ||
		!backupCheckpointHexID(
			boot.GetNetworkId(),
		) || boot.GetDataVolume() != "gp-mysql-green-"+strings.ToLower(attempt.ID)+"-data" ||
		observed.StageVolumeName != "gp-mysql-instance-"+strings.ToLower(attempt.ID) ||
		observed.StageDevice == 0 || observed.StageInode == 0 {
		return invalidMySQLLoader()
	}
	if plan.RestoreArtifact == nil || !backupCheckpointHexID(observed.ArtifactSHA256) ||
		observed.ArtifactSHA256 != plan.RestoreArtifact.SHA256 ||
		artifact.GetBackingProjectId() != plan.BackingProject || artifact.GetEnvironmentId() != plan.Environment ||
		artifact.GetBackingServiceId() != plan.Service || artifact.GetPointId() != plan.RecoveryPoint ||
		archive.GetFormat() != agentpb.BackupInstanceArchiveFormat_BACKUP_INSTANCE_ARCHIVE_FORMAT_MYSQL_SHELL_DUMP_V1 ||
		!nonzeroMySQLDigest(
			archive.GetFullTreeSha256(),
		) || observed.ArchiveTreeSHA256 != hex.EncodeToString(archive.GetFullTreeSha256()) ||
		!nonzeroMySQLDigest(
			archive.GetCatalogInventorySha256(),
		) || !nonzeroMySQLDigest(runtime.GetLocalImageIdSha256()) ||
		!backingcatalog.ValidImage(
			"mysql",
			"8.4",
			runtime.GetImageReference(),
		) || !strings.Contains(runtime.GetImageReference(), "@sha256:") {
		return invalidMySQLLoader()
	}
	tool, err := DecodeBackingInstanceMySQLTool(runtime.GetMysqlRestoreTool())
	if err != nil || tool.HostID != attempt.Executor.HostID {
		return invalidMySQLLoader()
	}
	catalog := hex.EncodeToString(archive.GetCatalogInventorySha256())
	imageID := "sha256:" + hex.EncodeToString(runtime.GetLocalImageIdSha256())
	candidate := mysql84protocol.InstanceCandidateRequest{
		TaskID: attempt.TaskID, AttemptID: attempt.ID, PointID: plan.RecoveryPoint, ServiceID: plan.Service,
		ImageReference: runtime.GetImageReference(), ImageID: imageID, ExpectedCatalogInventorySHA256: catalog,
	}
	bootDigest, err := candidate.Digest()
	if err != nil || !bytes.Equal(bootDigest[:], boot.GetRequestSha256()) {
		return invalidMySQLLoader()
	}
	loader := mysql84protocol.InstanceToolRequest{
		Operation: mysql84protocol.InstanceToolRestore, TaskID: attempt.TaskID, AttemptID: attempt.ID,
		PointID: plan.RecoveryPoint, ExpectedCatalogInventorySHA256: catalog, StagingVolume: observed.StageVolumeName,
		ToolImageReference: tool.Image.RepositoryDigest, ToolImageID: tool.LocalImageID,
		Runtime: mysql84protocol.InstanceRuntime{
			ContainerID:      observed.ContainerID,
			ImageID:          imageID,
			StartedAt:        startedAt,
			ServiceID:        plan.Service,
			ServerUUID:       observed.ServerUUID,
			DataVolume:       boot.GetDataVolume(),
			IsolationNetwork: boot.GetNetworkId(),
		},
	}
	loaderDigest, err := loader.Digest()
	if err != nil || observed.HelperRequestSHA256 != hex.EncodeToString(loaderDigest[:]) {
		return invalidMySQLLoader()
	}
	return nil
}

func nonzeroMySQLDigest(value []byte) bool {
	return len(value) == sha256.Size && [sha256.Size]byte(value) != [sha256.Size]byte{}
}

func invalidMySQLLoader() error {
	return errs.New(
		errs.KindStateConflict,
		"MySQL loader checkpoint differs from its isolated boot, archive or approved release",
	)
}
