package executionplan

import (
	"crypto/sha256"
	"encoding/hex"
	"strings"

	"github.com/AlanD20/groundplane/internal/common/mysql84protocol"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

func EncodeMySQLLoaderObservation(
	observation MySQLLoaderObservation,
) (*agentpb.BackingChangeMySQLLoaderObservation, error) {
	artifact, artifactErr := hex.DecodeString(observation.ArtifactSHA256)
	tree, treeErr := hex.DecodeString(observation.ArchiveTreeSHA256)
	helper, helperErr := hex.DecodeString(observation.HelperRequestSHA256)
	if artifactErr != nil || treeErr != nil || helperErr != nil ||
		!validMySQLLoaderWireObservation(observation, artifact, tree, helper) {
		return nil, invalidMySQLLoader()
	}
	return &agentpb.BackingChangeMySQLLoaderObservation{ContainerId: observation.ContainerID,
		StartedAtUnixNano: observation.StartedAtUnixNano, ServerUuid: observation.ServerUUID, ServerVersion: observation.ServerVersion,
		StageVolumeName: observation.StageVolumeName, StageDevice: observation.StageDevice, StageInode: observation.StageInode,
		ArtifactSha256: artifact, ArchiveTreeSha256: tree, HelperId: observation.HelperID, HelperRequestSha256: helper,
	}, nil
}

func DecodeMySQLLoaderObservation(wire *agentpb.BackingChangeMySQLLoaderObservation) (MySQLLoaderObservation, error) {
	if wire == nil || RejectUnknown(wire) != nil {
		return MySQLLoaderObservation{}, invalidMySQLLoader()
	}
	artifact, tree, helper := wire.GetArtifactSha256(), wire.GetArchiveTreeSha256(), wire.GetHelperRequestSha256()
	observation := MySQLLoaderObservation{
		ContainerID:       wire.GetContainerId(),
		StartedAtUnixNano: wire.GetStartedAtUnixNano(),
		ServerUUID:        wire.GetServerUuid(),
		ServerVersion:     wire.GetServerVersion(),
		StageVolumeName:   wire.GetStageVolumeName(),
		StageDevice:       wire.GetStageDevice(),
		StageInode:        wire.GetStageInode(),
		ArtifactSHA256:    hex.EncodeToString(artifact),
		ArchiveTreeSHA256: hex.EncodeToString(
			tree,
		),
		HelperID:            wire.GetHelperId(),
		HelperRequestSHA256: hex.EncodeToString(helper),
	}
	if !validMySQLLoaderWireObservation(observation, artifact, tree, helper) {
		return MySQLLoaderObservation{}, invalidMySQLLoader()
	}
	return observation, nil
}

func validMySQLLoaderWireObservation(observed MySQLLoaderObservation, artifact, tree, helper []byte) bool {
	emptyID := strings.Repeat("0", 2*sha256.Size)
	return backupCheckpointHexID(observed.ContainerID) && observed.ContainerID != emptyID &&
		backupCheckpointHexID(
			observed.HelperID,
		) && observed.HelperID != emptyID && observed.HelperID != observed.ContainerID &&
		observed.StartedAtUnixNano > 0 && mysql84protocol.ValidInstanceUUID(observed.ServerUUID) &&
		strings.TrimSpace(
			observed.ServerVersion,
		) == observed.ServerVersion && mysql84protocol.ValidateObservedServerVersion(observed.ServerVersion) == nil &&
		strings.HasPrefix(observed.StageVolumeName, "gp-mysql-instance-") && len(observed.StageVolumeName) <= 255 &&
		observed.StageDevice != 0 && observed.StageInode != 0 &&
		backupCheckpointHexID(observed.ArtifactSHA256) && nonzeroMySQLDigest(artifact) &&
		backupCheckpointHexID(observed.ArchiveTreeSHA256) && nonzeroMySQLDigest(tree) &&
		backupCheckpointHexID(observed.HelperRequestSHA256) && nonzeroMySQLDigest(helper)
}
