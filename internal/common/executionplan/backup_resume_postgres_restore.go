package executionplan

import (
	"bytes"

	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

func validPostgresRestoreResume(state *agentpb.BackupRestoreResume, step *agentpb.BackupStepAuthority) bool {
	if state == nil || step.GetRestore().GetPostgres() == nil || state.Cursor == nil ||
		state.Cursor.ObjectAttempt != 1 || state.Cursor.ConfigRecordSequence != 0 || state.Cursor.ConfigValueOrdinal != 0 ||
		state.Cursor.VolumeCursor != 0 || len(state.Cursor.CumulativeChainSha256) != 0 ||
		uint64(state.Cursor.ServiceCursor) > uint64(len(step.ConsumerServiceIds)) {
		return false
	}
	if state.Phase < agentpb.BackupRestorePhase_BACKUP_RESTORE_PHASE_TARGET_MUTATION {
		if state.ApplyStart != nil {
			return false
		}
	} else if !validBackupPostgresApply(state.ApplyStart) || state.ApplyStart.PointId != step.GetRestore().PointId ||
		state.ApplyStart.SourceSizeBytes != step.GetRestore().ExpectedEvidence.SourceSizeBytes ||
		!bytes.Equal(state.ApplyStart.SourceSha256, step.GetRestore().ExpectedEvidence.SourceSha256) {
		return false
	}
	if state.CheckpointSequence == 0 {
		return state.PrecedingCheckpoint == nil && state.Checkpoint == nil && state.Cursor.ServiceCursor == 0 &&
			state.Phase == agentpb.BackupRestorePhase_BACKUP_RESTORE_PHASE_ARTIFACT_VALIDATION
	}
	progress := state.DatabaseProgress
	if progress == nil || !backupCheckpointFence(state.PrecedingCheckpoint, step.StepDigest) {
		return false
	}
	restore := step.GetRestore()
	switch {
	case state.GetArtifactValidated() != nil:
		return backupResumeRestoreArtifactMatches(state.GetArtifactValidated(), restore) &&
			state.Phase == agentpb.BackupRestorePhase_BACKUP_RESTORE_PHASE_TARGET_PREPARATION
	case state.GetPostgresContainerObserved() != nil:
		return postgresObservationMatches(state.GetPostgresContainerObserved(), step) &&
			proto.Equal(state.GetPostgresContainerObserved(), progress.PostgresObserved) &&
			state.Phase == agentpb.BackupRestorePhase_BACKUP_RESTORE_PHASE_TARGET_PREPARATION
	case state.GetPostgresRestoreApplyStart() != nil:
		value := state.GetPostgresRestoreApplyStart()
		return proto.Equal(value, state.ApplyStart) && state.Cursor.ServiceCursor == 0 &&
			progress.StoppedConsumers == 0 && progress.ConsumerPhase == 0 &&
			state.Phase == agentpb.BackupRestorePhase_BACKUP_RESTORE_PHASE_TARGET_MUTATION
	case state.GetPostgresRestoreVerified() != nil:
		value := state.GetPostgresRestoreVerified()
		allStopped := int(progress.StoppedConsumers) == len(step.ConsumerServiceIds)
		return value.PointId == restore.PointId && backupCheckpointHexID(value.ContainerId) &&
			backupCheckpointDigest(value.VerificationSha256) && proto.Equal(value.Evidence, restore.ExpectedEvidence) &&
			proto.Equal(value, progress.PostgresVerified) && allStopped &&
			progress.RecoveredConsumers == 0 && progress.ConsumerPhase == 0 &&
			state.Phase == agentpb.BackupRestorePhase_BACKUP_RESTORE_PHASE_SERVICE_RECOVERY
	case state.GetPostgresServiceProgress() != nil:
		return validPostgresRestoreServiceProgress(state, step)
	case state.GetSourceCleanupCompleted() != nil:
		value := state.GetSourceCleanupCompleted()
		return value.PointId == restore.PointId && proto.Equal(value.Evidence, restore.ExpectedEvidence) &&
			state.Phase == agentpb.BackupRestorePhase_BACKUP_RESTORE_PHASE_TERMINAL
	default:
		return false
	}
}

func validPostgresRestoreServiceProgress(state *agentpb.BackupRestoreResume, step *agentpb.BackupStepAuthority) bool {
	value, progress := state.GetPostgresServiceProgress(), state.DatabaseProgress
	count := len(step.ConsumerServiceIds)
	if !validBackupPostgresService(value) || int(value.ServiceCursor) >= count ||
		value.ServiceId != step.ConsumerServiceIds[value.ServiceCursor] || state.Cursor.ServiceCursor != value.ServiceCursor {
		return false
	}
	switch state.Phase {
	case agentpb.BackupRestorePhase_BACKUP_RESTORE_PHASE_TARGET_MUTATION:
		switch value.Phase {
		case agentpb.BackupServicePhase_BACKUP_SERVICE_PHASE_STOP_INTENT:
			return progress.ConsumerPhase == value.Phase && progress.StoppedConsumers == value.ServiceCursor
		case agentpb.BackupServicePhase_BACKUP_SERVICE_PHASE_NOT_RUNNING,
			agentpb.BackupServicePhase_BACKUP_SERVICE_PHASE_STOPPED:
			return progress.ConsumerPhase == 0 && progress.StoppedConsumers == value.ServiceCursor+1
		}
	case agentpb.BackupRestorePhase_BACKUP_RESTORE_PHASE_SERVICE_RECOVERY:
		if progress.PostgresVerified == nil || int(progress.StoppedConsumers) != count {
			return false
		}
		remaining := count - int(value.ServiceCursor)
		switch value.Phase {
		case agentpb.BackupServicePhase_BACKUP_SERVICE_PHASE_RESTART_INTENT,
			agentpb.BackupServicePhase_BACKUP_SERVICE_PHASE_RESTARTED,
			agentpb.BackupServicePhase_BACKUP_SERVICE_PHASE_HEALTH_WAIT:
			return progress.ConsumerPhase == value.Phase && int(progress.RecoveredConsumers) == remaining-1
		case agentpb.BackupServicePhase_BACKUP_SERVICE_PHASE_NOT_RUNNING,
			agentpb.BackupServicePhase_BACKUP_SERVICE_PHASE_HEALTHY:
			return progress.ConsumerPhase == 0 && int(progress.RecoveredConsumers) == remaining
		}
	}
	return false
}
