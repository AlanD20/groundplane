package agent

import (
	"bytes"
	"testing"

	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

func TestBackupStagingFilenameEvidencePreservesExactJournalReplay(t *testing.T) {
	physical := &agentpb.BackupStagingInventory{Entries: []*agentpb.BackupRecoveredStage{{
		RecoveryKeySha256: bytes.Repeat([]byte{0x41}, 32),
		Files: []*agentpb.BackupRecoveredFile{{
			Role: agentpb.BackupRecoveredFileRole_BACKUP_RECOVERED_FILE_ROLE_SOURCE_PLAINTEXT, SizeBytes: 64,
			Sha256: bytes.Repeat([]byte{0x42}, 32), Partial: proto.Bool(true),
		}},
	}}}
	old := proto.CloneOf(physical)
	old.Entries[0].Files[0].Partial = nil
	if err := validateRetainedStagingInventory(physical, old, nil); err != nil {
		t.Fatalf("added filename evidence invalidated the exact original bytes: %v", err)
	}
	changed := proto.CloneOf(old)
	changed.Entries[0].Files[0].Sha256[0] = 0xff
	if err := validateRetainedStagingInventory(physical, changed, nil); err == nil {
		t.Fatal("original plan replay accepted changed bytes")
	}
	changed = proto.CloneOf(physical)
	changed.Entries[0].Files[0].Partial = proto.Bool(false)
	if err := validateRetainedStagingInventory(physical, changed, nil); err == nil {
		t.Fatal("new plan replay accepted a different observed filename state")
	}
}
