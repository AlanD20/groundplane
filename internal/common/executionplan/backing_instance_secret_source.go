package executionplan

import (
	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/backupsecret"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

// OpenBackingInstanceRestoreSecretSource validates the one candidate effect
// allowed to receive restore credentials. Its caller authenticates the grant.
func OpenBackingInstanceRestoreSecretSource(attempt workexecution.Attempt, plan backingchange.Plan,
	effect backingchange.Effect, encoded []byte,
) (*agentpb.BackupInstanceRestoreArtifact, []agentpb.BackupSecretSlotPurpose, error) {
	artifact, err := OpenBackingInstanceRestoreCandidateArtifact(attempt, plan, effect, encoded)
	if err != nil {
		return nil, nil, err
	}
	purposes := []agentpb.BackupSecretSlotPurpose{
		agentpb.BackupSecretSlotPurpose_BACKUP_SECRET_SLOT_PURPOSE_S3_ACCESS_KEY,
		agentpb.BackupSecretSlotPurpose_BACKUP_SECRET_SLOT_PURPOSE_S3_SECRET_KEY,
	}
	encryption := artifact.GetEncryption()
	if encryption.GetKind() == agentpb.BackupEncryption_BACKUP_ENCRYPTION_NONE &&
		plan.Operation == backingchange.ReplaceWithDatabase {
		return artifact, purposes, nil
	}
	if encryption.GetSecretSlotId() != backupsecret.CurrentAgeIdentitySlotID {
		return nil, nil, invalidBackingInstanceSecretSource()
	}
	return artifact, append(
		purposes,
		agentpb.BackupSecretSlotPurpose_BACKUP_SECRET_SLOT_PURPOSE_CURRENT_AGE_IDENTITY,
	), nil
}

// OpenBackingInstanceRestoreCandidateArtifact verifies the exact approved
// object and candidate effect independently of credential delivery policy.
func OpenBackingInstanceRestoreCandidateArtifact(attempt workexecution.Attempt, plan backingchange.Plan,
	effect backingchange.Effect, encoded []byte,
) (*agentpb.BackupInstanceRestoreArtifact, error) {
	if attempt.Validate() != nil || attempt.Executor.Executor != workexecution.Agent ||
		attempt.Direction != workexecution.Forward || attempt.FinishedAt != nil ||
		(plan.Operation != backingchange.RestoreInstance && plan.Operation != backingchange.ReplaceWithDatabase) ||
		plan.RestoreArtifact == nil || attempt.Input != effect.Plan || effect.Step != backingchange.VerifyCandidate {
		return nil, invalidInstanceRestoreInput()
	}
	first, err := (backingchange.Cutover{Plan: effect.Plan}).Begin(plan)
	if err != nil || first.Pending == nil || *first.Pending != effect {
		return nil, invalidInstanceRestoreInput()
	}
	artifact, err := OpenBackupInstanceRestoreArtifact(encoded, *plan.RestoreArtifact)
	if err != nil {
		return nil, err
	}
	if err := ValidateBackupInstanceRestoreArtifactForPlan(plan, artifact); err != nil {
		return nil, err
	}
	return artifact, nil
}

// NewBackingInstanceRestoreSecretValidator uses the same transient framing as
// Backup work after validating the exact approved instance artifact and effect.
func NewBackingInstanceRestoreSecretValidator(transfer *agentpb.BackupWorkSecretTransfer,
	identity workexecution.Identity, plan backingchange.Plan, effect backingchange.Effect, encoded []byte,
) (*BackupWorkSecretValidator, error) {
	if transfer == nil || transfer.SourceOrdinal != 0 || RejectUnknown(transfer) != nil {
		return nil, invalidBackingInstanceSecretSource()
	}
	attempt, err := workexecution.DecodeAgentAttempt(transfer.Attempt, identity)
	if err != nil {
		return nil, err
	}
	_, purposes, err := OpenBackingInstanceRestoreSecretSource(attempt, plan, effect, encoded)
	if err != nil {
		return nil, err
	}
	return newBackupWorkSecretValidator(transfer, purposes)
}

func invalidBackingInstanceSecretSource() error {
	return errs.New(errs.KindStateConflict, "Backing Service restore credential source is not authorized")
}
