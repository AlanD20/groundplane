package executionplan

import (
	"encoding/hex"
	"strings"

	"github.com/AlanD20/groundplane/internal/common/mysql84protocol"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

// EncodeBackingInstanceMySQLTool creates the secret-free selection embedded
// in the approved replacement runtime.
func EncodeBackingInstanceMySQLTool(
	pin mysql84protocol.RestoreToolPin,
) (*agentpb.BackingInstanceMySQLRestoreTool, error) {
	if err := pin.Validate(); err != nil {
		return nil, err
	}
	config, err := hex.DecodeString(strings.TrimPrefix(pin.Image.ConfigDigest, "sha256:"))
	if err != nil {
		return nil, invalidBackingInstanceRuntime()
	}
	local, err := hex.DecodeString(strings.TrimPrefix(pin.LocalImageID, "sha256:"))
	if err != nil {
		return nil, invalidBackingInstanceRuntime()
	}
	return &agentpb.BackingInstanceMySQLRestoreTool{HostId: pin.HostID, Architecture: pin.Image.Architecture,
		Variant: pin.Image.Variant, ImageReference: pin.Image.RepositoryDigest, ConfigDigestSha256: config, LocalImageIdSha256: local}, nil
}

func DecodeBackingInstanceMySQLTool(
	tool *agentpb.BackingInstanceMySQLRestoreTool,
) (mysql84protocol.RestoreToolPin, error) {
	if tool == nil || RejectUnknown(tool) != nil || !backupCheckpointDigest(tool.GetConfigDigestSha256()) ||
		!backupCheckpointDigest(tool.GetLocalImageIdSha256()) {
		return mysql84protocol.RestoreToolPin{}, invalidBackingInstanceRuntime()
	}
	pin := mysql84protocol.RestoreToolPin{HostID: tool.GetHostId(), Image: mysql84protocol.ReleaseImage{
		Architecture: tool.GetArchitecture(), Variant: tool.GetVariant(), RepositoryDigest: tool.GetImageReference(),
		ConfigDigest: "sha256:" + hex.EncodeToString(tool.GetConfigDigestSha256()),
	}, LocalImageID: "sha256:" + hex.EncodeToString(tool.GetLocalImageIdSha256())}
	if err := pin.Validate(); err != nil {
		return mysql84protocol.RestoreToolPin{}, err
	}
	return pin, nil
}

// ValidateBackingInstanceRuntimeHost compares the already validated runtime
// with the exact selected placement or authenticated assignment.
func ValidateBackingInstanceRuntimeHost(runtime *agentpb.BackingInstanceRuntime, hostID string) error {
	if tool := runtime.GetMysqlRestoreTool(); tool != nil && tool.GetHostId() != hostID {
		return invalidBackingInstanceRuntime()
	}
	return nil
}
