package backup

import (
	"bytes"
	"testing"

	"github.com/AlanD20/groundplane/internal/common/backupformat"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

func TestInstanceCaptureStagingRecoveryDistinguishesPartialFromFinal(t *testing.T) {
	capture := &agentpb.BackupCaptureAuthority{
		PointId:    ids.New(ids.KindRecoveryPoint),
		Encryption: &agentpb.BackupEncryptionAuthority{Kind: agentpb.BackupEncryption_BACKUP_ENCRYPTION_AGE},
		Source: &agentpb.BackupCaptureAuthority_Instance{Instance: &agentpb.BackupInstanceCaptureAuthority{
			Staging: &agentpb.BackupInstanceStagingAuthority{MaxPlaintextBytes: 8192},
		}},
	}
	start := &agentpb.BackupInstanceCaptureStart{PointId: capture.PointId}
	started := &agentpb.BackupCaptureResume{
		Phase: agentpb.BackupCapturePhase_BACKUP_CAPTURE_PHASE_CAPTURING, CheckpointSequence: 2,
		InstanceStart: proto.CloneOf(start),
		Checkpoint: &agentpb.BackupCaptureResume_InstanceCaptureStartCheckpoint{
			InstanceCaptureStartCheckpoint: start,
		},
	}
	beforeStart := &agentpb.BackupCaptureResume{Phase: agentpb.BackupCapturePhase_BACKUP_CAPTURE_PHASE_CAPTURING}
	digest := bytes.Repeat([]byte{0x7b}, 32)
	plain := &agentpb.BackupRecoveredFile{
		Role: agentpb.BackupRecoveredFileRole_BACKUP_RECOVERED_FILE_ROLE_SOURCE_PLAINTEXT, SizeBytes: 4096,
		Sha256: bytes.Repeat([]byte{0x2a}, 32), Partial: proto.Bool(false),
	}
	partial := proto.CloneOf(plain)
	partial.Partial = proto.Bool(true)
	stored := &agentpb.BackupRecoveredFile{
		Role: agentpb.BackupRecoveredFileRole_BACKUP_RECOVERED_FILE_ROLE_STORED_OBJECT, SizeBytes: 1024,
		Sha256: bytes.Repeat([]byte{0x5b}, 32), Partial: proto.Bool(true),
	}
	entry := &agentpb.BackupRecoveredStage{RecoveryKeySha256: bytes.Repeat([]byte{0x6a}, 32)}
	decision := func(retained *agentpb.BackupCaptureResume, files ...*agentpb.BackupRecoveredFile) (*agentpb.BackupStagingDisposition, error) {
		entry.Files = files
		return instanceCapturePrefix(entry, capture, retained, digest)
	}
	for _, retained := range []*agentpb.BackupCaptureResume{beforeStart, started} {
		got, err := decision(retained, partial)
		if err != nil || got.GetDiscardRecovered() == nil || got.GetDatabaseGuard() != nil {
			t.Fatalf("partial TAR did not discard only the archive stage: %v, %v", got, err)
		}
	}
	if got, err := decision(beforeStart, plain); err == nil || got != nil {
		t.Fatalf("finalized TAR without acknowledged writer gained authority: %v, %v", got, err)
	}
	if got, err := decision(started, partial, stored); err == nil || got != nil {
		t.Fatalf("partial TAR with derived ciphertext gained authority: %v, %v", got, err)
	}
	unknown := proto.CloneOf(plain)
	unknown.Partial = nil
	if got, err := decision(started, unknown); err == nil || got != nil {
		t.Fatalf("archive without filename evidence gained authority: %v, %v", got, err)
	}
	bound, err := backupformat.AgeStoredSize(plain.GetSizeBytes())
	if err != nil {
		t.Fatal(err)
	}
	for _, files := range [][]*agentpb.BackupRecoveredFile{{plain}, {plain, stored}} {
		got, err := decision(started, files...)
		if err != nil {
			t.Fatalf("resume finalized TAR: %v", err)
		}
		resume := got.GetResumePrepared()
		if resume == nil || resume.RemainingGrowth != agentpb.BackupRemainingGrowth_BACKUP_REMAINING_GROWTH_BOUNDED ||
			resume.RequiredGrowthBytes != bound || !bytes.Equal(resume.AssignmentResumeSha256, digest) ||
			len(resume.ExpectedFiles) != len(files) || (resume.RestartDatabaseEncryption != nil) != (len(files) == 2) {
			t.Fatalf("wrong resume evidence: %v", resume)
		}
		inventory := &agentpb.BackupStagingInventory{Entries: []*agentpb.BackupRecoveredStage{entry}}
		inventorySHA, err := executionplan.BackupStagingInventorySHA256(inventory)
		if err != nil {
			t.Fatal(err)
		}
		if err := executionplan.ValidateBackupStagingRecoveryPlan(inventory, &agentpb.BackupStagingRecoveryPlan{
			InventorySha256: inventorySHA, Dispositions: []*agentpb.BackupStagingDisposition{got},
		}); err != nil {
			t.Fatalf("resume did not preserve the exact inventoried representation: %v", err)
		}
	}
}
