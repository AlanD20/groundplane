package executionplan

import (
	"bytes"
	"crypto/sha256"
	"time"

	"github.com/AlanD20/groundplane/internal/common/postgres16protocol"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

// PostgresRecoveryObservation is the result of checking the isolated cluster
// before stopping it for storage adoption. Subsequent execution must still
// prove clean shutdown, storage adoption and isolation of the serving runtime.
type PostgresRecoveryObservation struct {
	ContainerID               string            `json:"container_id"`
	StartedAt                 time.Time         `json:"started_at"`
	ServerVersion             string            `json:"server_version"`
	ImageID                   [sha256.Size]byte `json:"image_id"`
	CatalogSHA256             [sha256.Size]byte `json:"catalog_sha256"`
	PayloadDevice             uint64            `json:"payload_device"`
	PayloadInode              uint64            `json:"payload_inode"`
	DataInode                 uint64            `json:"data_inode"`
	LogicalRestoreToolVersion string            `json:"logical_restore_tool_version,omitempty"`
}

// PostgresShutdownObservation binds a clean stop to the same isolated engine
// generation whose catalog and data inode were already verified.
type PostgresShutdownObservation struct {
	ContainerID   string            `json:"container_id"`
	StartedAt     time.Time         `json:"started_at"`
	FinishedAt    time.Time         `json:"finished_at"`
	ControlSHA256 [sha256.Size]byte `json:"control_sha256"`
}

func DecodePostgresShutdownObservation(
	wire *agentpb.BackingChangePostgresShutdown,
) (PostgresShutdownObservation, error) {
	if wire == nil || RejectUnknown(wire) != nil || !backupCheckpointHexID(wire.GetContainerId()) ||
		wire.GetStartedAtUnixNano() <= 0 || wire.GetFinishedAtUnixNano() <= wire.GetStartedAtUnixNano() ||
		!backupCheckpointDigest(
			wire.GetControlSha256(),
		) || [sha256.Size]byte(wire.GetControlSha256()) == ([sha256.Size]byte{}) {
		return PostgresShutdownObservation{}, invalidBackingChangeDelivery()
	}
	return PostgresShutdownObservation{
		ContainerID: wire.GetContainerId(), StartedAt: time.Unix(0, wire.GetStartedAtUnixNano()).UTC(),
		FinishedAt: time.Unix(0, wire.GetFinishedAtUnixNano()).
			UTC(),
		ControlSHA256: [sha256.Size]byte(wire.GetControlSha256()),
	}, nil
}

func EncodePostgresShutdownObservation(observed PostgresShutdownObservation) *agentpb.BackingChangePostgresShutdown {
	return &agentpb.BackingChangePostgresShutdown{
		ContainerId: observed.ContainerID, StartedAtUnixNano: observed.StartedAt.UnixNano(),
		FinishedAtUnixNano: observed.FinishedAt.UnixNano(), ControlSha256: observed.ControlSHA256[:],
	}
}

func ValidatePostgresShutdownObservation(observed PostgresShutdownObservation, recovered PostgresRecoveryObservation,
	deadline, at time.Time,
) error {
	if observed.ContainerID != recovered.ContainerID || !observed.StartedAt.Equal(recovered.StartedAt) ||
		!observed.FinishedAt.After(
			recovered.StartedAt,
		) || !observed.FinishedAt.Before(deadline) || observed.FinishedAt.After(at) ||
		observed.ControlSHA256 == ([sha256.Size]byte{}) {
		return errs.New(
			errs.KindStateConflict,
			"postgres shutdown differs from the verified isolated engine generation",
		)
	}
	return nil
}

func DecodePostgresRecoveryObservation(
	wire *agentpb.BackingChangePostgresRecovery,
) (PostgresRecoveryObservation, error) {
	if wire == nil || RejectUnknown(wire) != nil || !backupCheckpointHexID(wire.GetContainerId()) ||
		wire.GetStartedAtUnixNano() <= 0 || !backupCheckpointDigest(wire.GetImageId()) ||
		!backupCheckpointDigest(
			wire.GetCatalogSha256(),
		) || wire.GetPayloadDevice() == 0 || wire.GetPayloadInode() == 0 ||
		wire.GetDataInode() == 0 || wire.GetDataInode() == wire.GetPayloadInode() {
		return PostgresRecoveryObservation{}, invalidBackingChangeDelivery()
	}
	version, err := postgres16protocol.ParseServerVersion(wire.GetServerVersion())
	if err != nil || version != wire.GetServerVersion() {
		return PostgresRecoveryObservation{}, invalidBackingChangeDelivery()
	}
	logicalTool := wire.GetLogicalRestoreToolVersion()
	if logicalTool != "" {
		tool, err := postgres16protocol.ParseServerVersion(logicalTool)
		if err != nil || tool != logicalTool {
			return PostgresRecoveryObservation{}, invalidBackingChangeDelivery()
		}
	}
	return PostgresRecoveryObservation{
		ContainerID: wire.GetContainerId(), StartedAt: time.Unix(0, wire.GetStartedAtUnixNano()).UTC(), ServerVersion: version,
		ImageID: [sha256.Size]byte(wire.GetImageId()), CatalogSHA256: [sha256.Size]byte(wire.GetCatalogSha256()),
		PayloadDevice: wire.GetPayloadDevice(), PayloadInode: wire.GetPayloadInode(), DataInode: wire.GetDataInode(),
		LogicalRestoreToolVersion: logicalTool,
	}, nil
}

func EncodePostgresRecoveryObservation(observed PostgresRecoveryObservation) *agentpb.BackingChangePostgresRecovery {
	return &agentpb.BackingChangePostgresRecovery{
		ContainerId: observed.ContainerID, StartedAtUnixNano: observed.StartedAt.UnixNano(), ServerVersion: observed.ServerVersion,
		ImageId: observed.ImageID[:], CatalogSha256: observed.CatalogSHA256[:], PayloadDevice: observed.PayloadDevice,
		PayloadInode: observed.PayloadInode, DataInode: observed.DataInode, LogicalRestoreToolVersion: observed.LogicalRestoreToolVersion,
	}
}

// ValidatePostgresRecoveryObservation binds the observed generation to its
// durable launch before recording evidence that survives a clean shutdown.
func ValidatePostgresRecoveryObservation(observed PostgresRecoveryObservation,
	launch *agentpb.BackingChangeCandidateLaunch, attempt workexecution.Attempt,
	archive *agentpb.BackupInstanceArchiveEvidence, runtime *agentpb.BackingInstanceRuntime, at time.Time,
) error {
	postgres := launch.GetPostgres()
	version, versionErr := postgres16protocol.ParseServerVersion(observed.ServerVersion)
	if postgres == nil || attempt.StartedAt == nil || observed.StartedAt.IsZero() ||
		observed.StartedAt.Before(*attempt.StartedAt) || observed.StartedAt.After(at) ||
		!observed.StartedAt.Before(attempt.Deadline) || versionErr != nil || version != observed.ServerVersion ||
		observed.LogicalRestoreToolVersion != "" || observed.ContainerID != launch.GetContainerId() || observed.PayloadDevice != postgres.GetPayloadDevice() ||
		observed.PayloadInode != postgres.GetPayloadInode() || observed.DataInode != postgres.GetDataInode() ||
		archive.GetFormat() != agentpb.BackupInstanceArchiveFormat_BACKUP_INSTANCE_ARCHIVE_FORMAT_POSTGRES_BASE_BACKUP_V1 ||
		!bytes.Equal(observed.CatalogSHA256[:], archive.GetCatalogInventorySha256()) ||
		!bytes.Equal(observed.ImageID[:], runtime.GetLocalImageIdSha256()) {
		return errs.New(
			errs.KindStateConflict,
			"postgres recovery differs from the recorded candidate or sealed inputs",
		)
	}
	return nil
}

// ValidatePostgresLogicalRecoveryObservation binds the actual imported cluster
// to its durable pre-initdb launch. Unlike a base backup, a custom dump cannot
// supply the new cluster's catalog digest or data inode before import.
func ValidatePostgresLogicalRecoveryObservation(
	observed PostgresRecoveryObservation,
	launch *agentpb.BackingChangeCandidateLaunch,
	attempt workexecution.Attempt,
	runtime *agentpb.BackingInstanceRuntime,
	at time.Time,
) error {
	logical := launch.GetPostgresLogical()
	version, versionErr := postgres16protocol.ParseServerVersion(observed.ServerVersion)
	if logical == nil || attempt.StartedAt == nil || observed.StartedAt.IsZero() ||
		observed.StartedAt.Before(*attempt.StartedAt) ||
		observed.StartedAt.After(at) ||
		!observed.StartedAt.Before(attempt.Deadline) ||
		versionErr != nil ||
		version != observed.ServerVersion ||
		observed.LogicalRestoreToolVersion != version ||
		observed.ContainerID != launch.GetContainerId() ||
		observed.PayloadDevice != logical.GetPayloadDevice() ||
		observed.PayloadInode != logical.GetPayloadInode() ||
		observed.DataInode == 0 ||
		observed.DataInode == observed.PayloadInode ||
		observed.CatalogSHA256 == ([sha256.Size]byte{}) ||
		!bytes.Equal(observed.ImageID[:], runtime.GetLocalImageIdSha256()) {
		return errs.New(
			errs.KindStateConflict,
			"logical postgres recovery differs from the recorded candidate or sealed inputs",
		)
	}
	return nil
}
