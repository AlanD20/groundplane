package executionplan

import (
	"bytes"
	"strings"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

// ValidateBackingChangeLaunch checks the durable pre-start receipt for the
// candidate. The operation owner separately checks the active effect grant.
func ValidateBackingChangeLaunch(request *agentpb.BackingChangeLaunchRequest, attempt workexecution.Attempt,
	format agentpb.BackupInstanceArchiveFormat,
) error {
	if err := validateBackingChangeLaunchScope(request, attempt); err != nil {
		return err
	}
	switch action := request.GetAction().(type) {
	case *agentpb.BackingChangeLaunchRequest_Lookup:
		if action.Lookup {
			return nil
		}
	case *agentpb.BackingChangeLaunchRequest_Record:
		launch := action.Record
		if !backupCheckpointHexID(launch.GetContainerId()) {
			break
		}
		switch format {
		case agentpb.BackupInstanceArchiveFormat_BACKUP_INSTANCE_ARCHIVE_FORMAT_POSTGRES_BASE_BACKUP_V1:
			pg := launch.GetPostgres()
			if pg.GetStageVolumeName() == "gp-pg-instance-"+strings.ToLower(attempt.ID) &&
				pg.GetPayloadDevice() > 0 && pg.GetPayloadInode() > 0 && pg.GetDataInode() > 0 &&
				pg.GetPayloadInode() != pg.GetDataInode() {
				return nil
			}
		case agentpb.BackupInstanceArchiveFormat_BACKUP_INSTANCE_ARCHIVE_FORMAT_MYSQL_SHELL_DUMP_V1:
			mysql := launch.GetMysql()
			if mysql.GetDataVolume() == "gp-mysql-green-"+strings.ToLower(attempt.ID)+"-data" &&
				backupCheckpointHexID(mysql.GetNetworkId()) && backupCheckpointDigest(mysql.GetRequestSha256()) {
				return nil
			}
		}
	}
	return invalidBackingChangeDelivery()
}

func validateBackingChangeLaunchScope(
	request *agentpb.BackingChangeLaunchRequest,
	attempt workexecution.Attempt,
) error {
	if request == nil || RejectUnknown(request) != nil || request.GetEffectSequence() != 1 ||
		request.GetGrantRevision() <= 0 ||
		attempt.Direction != workexecution.Forward ||
		attempt.StartedAt == nil {
		return invalidBackingChangeDelivery()
	}
	claimed, err := workexecution.DecodeAgentAttempt(request.GetAttempt(), attempt.Executor)
	if err != nil || !workexecution.SameAssignment(claimed, attempt) {
		return invalidBackingChangeDelivery()
	}
	return nil
}

// ValidateBackingChangeLogicalLaunch checks either lookup or the exact
// pre-initdb stage and input authorized by the logical replacement plan.
func ValidateBackingChangeLogicalLaunch(request *agentpb.BackingChangeLaunchRequest, attempt workexecution.Attempt,
	plan backingchange.Plan, artifact *agentpb.BackupInstanceRestoreArtifact,
) error {
	if err := validateBackingChangeLaunchScope(request, attempt); err != nil {
		return err
	}
	if plan.Operation != backingchange.ReplaceWithDatabase ||
		ValidateBackupInstanceRestoreArtifactForPlan(plan, artifact) != nil {
		return invalidBackingChangeDelivery()
	}
	if request.GetLookup() {
		return nil
	}
	launch := request.GetRecord()
	logical := launch.GetPostgresLogical()
	expected := artifact.GetExpectedEvidence()
	if !backupCheckpointHexID(launch.GetContainerId()) ||
		logical.GetStageVolumeName() != "gp-pg-instance-"+strings.ToLower(attempt.ID) ||
		logical.GetPayloadDevice() == 0 ||
		logical.GetPayloadInode() == 0 ||
		logical.GetCandidateVolumeId() != plan.CandidateVolume ||
		logicalReplacementReference(logical.GetArtifact()) != *plan.RestoreArtifact ||
		logical.GetSourceBytes() != expected.GetSourceSizeBytes() ||
		!bytes.Equal(logical.GetSourceSha256(), expected.GetSourceSha256()) {
		return invalidBackingChangeDelivery()
	}
	return nil
}
