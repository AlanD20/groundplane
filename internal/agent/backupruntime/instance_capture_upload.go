package backupruntime

import (
	"context"

	"github.com/AlanD20/groundplane/internal/agent/backupartifact"
	"github.com/AlanD20/groundplane/internal/agent/checkpointdelivery"
	"github.com/AlanD20/groundplane/internal/common/backupformat"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/infra/backupstage"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

// uploadInstanceCapture joins the canonical source and its evidence to the
// existing age and object flow. The caller must retire the separately owned
// engine tree before reporting SourceCleanupCompleted.
func uploadInstanceCapture(ctx context.Context, assignment *agentpb.BackupWorkAssignment, ordinal uint32,
	captured CaptureStage, archive *agentpb.BackupInstanceArchiveEvidence, resume *agentpb.BackupCaptureResume,
	delivery *checkpointdelivery.Backup, exchange SourceExchange,
) (*agentpb.BackupArtifactPrepared, error) {
	steps := assignment.GetInput().GetSteps()
	if uint64(ordinal) >= uint64(len(steps)) || delivery == nil || exchange == nil {
		return nil, errs.New(errs.KindStateConflict, "instance backup upload requires its acknowledged capture")
	}
	capture := steps[ordinal].GetCapture()
	plaintext := captured.SourceEvidence
	if capture.GetEncryption().GetKind() != agentpb.BackupEncryption_BACKUP_ENCRYPTION_AGE ||
		capture.GetInstance() == nil || plaintext.Name != executionplan.BackupSourceStagingFinal ||
		plaintext.Size == 0 || captured.Source == nil || captured.Stage == nil || archive == nil || resume == nil {
		return nil, errs.New(errs.KindStateConflict, "instance backup staging or encryption authority is incomplete")
	}
	storedSize, err := backupformat.AgeStoredSize(plaintext.Size)
	if err != nil {
		return nil, err
	}
	if plaintext.Size > capture.GetInstance().GetStaging().GetMaxPlaintextBytes() ||
		archive.TreeSizeBytes > capture.GetInstance().GetStaging().GetMaxTreeBytes() ||
		archive.EntryCount > capture.GetInstance().
			GetStaging().
			GetMaxEntries() ||
		archive.TreeSizeBytes >= plaintext.Size {
		return nil, errs.New(errs.KindStateConflict, "instance backup archive exceeds captured staging limits")
	}
	if err := executionplan.ValidateBackupInstanceArchiveEvidence(archive); err != nil {
		return nil, err
	}
	var stored *backupstage.Artifact
	var storedEvidence backupstage.ArtifactEvidence
	err = exchange.ConsumeBackupSecret(ctx, assignment.Attempt, ordinal,
		agentpb.BackupSecretSlotPurpose_BACKUP_SECRET_SLOT_PURPOSE_CURRENT_AGE_IDENTITY, func(identity []byte) error {
			var encryptErr error
			stored, storedEvidence, encryptErr = backupartifact.EncryptSource(
				ctx,
				capture.Encryption,
				identity,
				captured.Stage,
				captured.Source,
				backupformat.Evidence{SizeBytes: plaintext.Size, SHA256: plaintext.SHA256},
				captured.Stored,
			)
			return encryptErr
		})
	if err != nil {
		return nil, err
	}
	if storedEvidence.Size != storedSize || storedEvidence.Name != executionplan.BackupStoredStagingFinal {
		return nil, errs.New(errs.KindStateConflict, "encrypted instance backup differs from its capture evidence")
	}
	prepared := &agentpb.BackupArtifactPrepared{
		PointId: capture.PointId,
		Evidence: &agentpb.BackupArtifactEvidence{
			SourceSizeBytes: plaintext.Size, SourceSha256: plaintext.SHA256[:],
			StoredSizeBytes: storedEvidence.Size, StoredSha256: storedEvidence.SHA256[:],
		},
		Finals: &agentpb.BackupStagingFinals{
			SourceRelativeName: plaintext.Name, StoredRelativeName: storedEvidence.Name, SameInode: proto.Bool(false),
		},
		Archive: &agentpb.BackupArtifactPrepared_Instance{Instance: proto.CloneOf(archive)},
	}
	if !executionplan.BackupInstancePreparedMatchesCapture(prepared, capture) ||
		resume.PreparedArtifact != nil && !proto.Equal(resume.PreparedArtifact, prepared) {
		return nil, errs.New(
			errs.KindStateConflict,
			"instance backup archive differs from its acknowledged preparation",
		)
	}
	if _, err := uploadCapture(ctx, assignment, ordinal, prepared, stored, delivery, exchange); err != nil {
		return nil, err
	}
	return prepared, nil
}
