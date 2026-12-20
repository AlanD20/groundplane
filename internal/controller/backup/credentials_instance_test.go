package backup

import (
	"bytes"
	"crypto/sha256"
	"testing"

	"github.com/AlanD20/groundplane/internal/common/backupsecret"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/controller/secretvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/backupsecrets"
	"github.com/AlanD20/groundplane/internal/infra/etcd/entryvalues"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

func TestMySQLInstanceBackupPasswordBindsSealedSlotBeforeOpening(t *testing.T) {
	const expected = "backup-only 'password'\nwith a newline"
	for _, test := range []struct {
		name       string
		plaintext  []byte
		changeSlot func(*agentpb.RevisionDigest)
		wantErr    errs.Kind
		shouldOpen bool
	}{
		{name: "exact applied generation", plaintext: []byte(expected), shouldOpen: true},
		{name: "different revision", plaintext: []byte(expected), wantErr: errs.KindStateConflict,
			changeSlot: func(slot *agentpb.RevisionDigest) { slot.ModRevision++ }},
		{name: "different digest", plaintext: []byte(expected), wantErr: errs.KindStateConflict,
			changeSlot: func(slot *agentpb.RevisionDigest) { slot.Sha256[0] ^= 0xFF }},
		{name: "oversized plaintext", plaintext: bytes.Repeat([]byte{'a'}, int(executionplan.MaximumBackupMySQLInstancePasswordBytes)+1),
			wantErr: errs.KindValidationFailed, shouldOpen: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			environmentID := ids.New(ids.KindEnvironment)
			crypt := &observingBackupSecretCrypt{}
			protector, err := secretvalue.NewProtector(crypt, crypt)
			if err != nil {
				t.Fatal(err)
			}
			resolver := &BackupSecretResolver{protector: protector}
			digest := sha256.Sum256([]byte("exact sealed applied generation"))
			slot := &agentpb.RevisionDigest{ModRevision: 7, Sha256: digest[:]}
			ciphertext := bytes.Clone(test.plaintext)
			metadata := secretCredentialEvidence(ciphertext)
			evidence := &backupsecrets.MySQLInstancePasswordEvidence{
				Slot: proto.CloneOf(slot),
				Encrypted: entryvalues.SecretGeneration{
					EnvironmentID: environmentID, EnvelopeVersion: metadata.EnvelopeVersion, Cipher: metadata.Cipher,
					DigestAlgorithm: metadata.DigestAlgorithm, CiphertextSHA256: metadata.CiphertextSHA256, Ciphertext: ciphertext,
				},
			}
			defer evidence.Clear()
			if test.changeSlot != nil {
				test.changeSlot(evidence.Slot)
			}
			capture := &agentpb.BackupCaptureAuthority{
				Source: &agentpb.BackupCaptureAuthority_Instance{Instance: &agentpb.BackupInstanceCaptureAuthority{
					Adapter: &agentpb.BackupInstanceCaptureAuthority_Mysql{
						Mysql: &agentpb.BackupMySQLInstanceCaptureAuthority{
							BackupAccount: "root", PasswordSlotId: backupsecret.MySQLInstanceBackupPasswordSlotID, PasswordSlot: slot,
						},
					},
				}},
			}
			step := &agentpb.BackupStepAuthority{Operation: &agentpb.BackupStepAuthority_Capture{Capture: capture}}
			value, err := resolver.openMySQLInstanceBackupPassword(t.Context(), step, environmentID, evidence)
			defer clear(value)
			if test.wantErr != 0 {
				if kind, _ := errs.KindOf(err); kind != test.wantErr || len(value) != 0 {
					t.Fatalf("slot failure = %v, want kind %d and no plaintext", err, test.wantErr)
				}
			} else if err != nil || !bytes.Equal(value, []byte(expected)) {
				t.Fatalf("exact applied password was not opened: %v", err)
			}
			if test.shouldOpen != (crypt.openCalls == 1) {
				t.Fatalf("protector called %d times", crypt.openCalls)
			}
			if test.shouldOpen && (!allZeroBytes(ciphertext) || !allZeroBytes(crypt.returned[0])) {
				t.Fatal("opening retained ciphertext or provider plaintext")
			}
		})
	}
}
