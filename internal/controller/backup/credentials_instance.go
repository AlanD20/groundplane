package backup

import (
	"context"
	"unicode/utf8"

	"github.com/AlanD20/groundplane/internal/common/backupsecret"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/controller/secretvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/backupsecrets"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

func (resolver *BackupSecretResolver) openMySQLInstanceBackupPassword(ctx context.Context,
	step *agentpb.BackupStepAuthority, environmentID string, evidence *backupsecrets.MySQLInstancePasswordEvidence,
) ([]byte, error) {
	mysql := step.GetCapture().GetInstance().GetMysql()
	if mysql == nil || evidence == nil || evidence.Slot == nil || mysql.GetBackupAccount() != "root" ||
		mysql.GetPasswordSlotId() != backupsecret.MySQLInstanceBackupPasswordSlotID ||
		!proto.Equal(evidence.Slot, mysql.GetPasswordSlot()) || evidence.Encrypted.EnvironmentID != environmentID {
		return nil, errs.New(errs.KindStateConflict, "instance backup credential authority is unavailable or changed")
	}
	record := &evidence.Encrypted
	ciphertext := record.Ciphertext
	record.Ciphertext = nil
	envelope, err := secretvalue.RestoreOwned(secretvalue.Metadata{
		Version: secretvalue.EnvelopeVersion(record.EnvelopeVersion),
		Cipher:  secretvalue.CipherSuite(record.Cipher),
		Digest: secretvalue.Digest{
			Algorithm: secretvalue.DigestAlgorithm(record.DigestAlgorithm),
			Value:     record.CiphertextSHA256,
		},
	}, ciphertext)
	if err != nil {
		return nil, err
	}
	defer envelope.Clear()
	var value []byte
	err = resolver.protector.OpenOwned(ctx, &envelope, func(plaintext []byte) error {
		if len(plaintext) > 0 && uint64(len(plaintext)) <= executionplan.MaximumBackupMySQLInstancePasswordBytes &&
			utf8.Valid(plaintext) {
			value = append([]byte(nil), plaintext...)
		}
		return nil
	})
	if err != nil {
		clear(value)
		return nil, err
	}
	if len(value) == 0 {
		return nil, errs.New(
			errs.KindValidationFailed,
			"MySQL instance backup requires a populated UTF-8 password Entry within its size limit",
		)
	}
	return value, nil
}
