package backup

import (
	"bytes"
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/controller/secretvalue"
	ageinfra "github.com/AlanD20/groundplane/internal/infra/age"
	changestore "github.com/AlanD20/groundplane/internal/infra/etcd/backingchange"
)

func TestMySQLCandidateBootstrapOpensOnlyOriginalEncryptedAuthority(t *testing.T) {
	ctx := context.Background()
	keypair, err := ageinfra.GenerateKeypair()
	if err != nil {
		t.Fatal(err)
	}
	cipher := mysqlBootstrapTestCipher{keypair}
	protector, err := secretvalue.NewProtector(cipher, cipher)
	if err != nil {
		t.Fatal(err)
	}
	binding := changestore.MySQLBootstrapBinding{
		Attempt: changestore.AttemptRef{TaskID: ids.New(ids.KindTask), WorkID: ids.New(ids.KindWorkItem),
			AttemptID: ids.New(ids.KindAttempt), Executor: workexecution.Identity{Executor: workexecution.Agent,
				AgentID: ids.New(ids.KindAgent), HostID: ids.New(ids.KindHost), Generation: 1}},
		GrantRevision: 10, BootSHA256: strings.Repeat("c", 64),
		RuntimeInput:  workexecution.Input{ID: ids.New(ids.KindPlan), SHA256: strings.Repeat("a", 64)},
		ArtifactInput: workexecution.Input{ID: ids.New(ids.KindPlan), SHA256: strings.Repeat("b", 64)},
		Deadline:      time.Now().UTC().Add(time.Minute),
	}
	credential, err := sealMySQLCandidateBootstrap(ctx, protector, binding)
	if err != nil {
		t.Fatal(err)
	}
	defer credential.Clear()
	var saved []byte
	var buffer []byte
	defer func() { clear(saved) }()
	if err := openMySQLCandidateBootstrap(ctx, protector, credential, binding, func(password []byte) error {
		saved = bytes.Clone(password)
		buffer = password
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if len(saved) != 43 || bytes.Contains(credential.Ciphertext, saved) ||
		!bytes.Equal(buffer, make([]byte, len(saved))) {
		t.Fatal("candidate bootstrap storage or callback retained plaintext")
	}
	if err := openMySQLCandidateBootstrap(ctx, protector, credential, binding, func(password []byte) error {
		if !bytes.Equal(saved, password) {
			t.Error("reopening returned a different candidate credential")
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	privateFailure := errors.New("private consumer failure")
	err = openMySQLCandidateBootstrap(ctx, protector, credential, binding, func([]byte) error { return privateFailure })
	if err == nil || strings.Contains(err.Error(), privateFailure.Error()) {
		t.Fatal("candidate bootstrap consumer failure escaped the protected boundary")
	}
	rebound := binding
	rebound.Attempt.Executor.Generation++
	credential.Binding = rebound
	rejected := func([]byte) error {
		t.Fatal("invalid encrypted candidate authority reached the credential consumer")
		return nil
	}
	if err := openMySQLCandidateBootstrap(ctx, protector, credential, rebound, rejected); err == nil {
		t.Fatal("credential was decrypted using a changed Agent generation")
	}
	credential.Ciphertext[0] ^= 0x80
	if err := openMySQLCandidateBootstrap(ctx, protector, credential, binding, rejected); err == nil {
		t.Fatal("credential was decrypted using a tampered ciphertext")
	}
}

type mysqlBootstrapTestCipher struct{ ageinfra.Keypair }

func (cipher mysqlBootstrapTestCipher) Seal(_ context.Context, plaintext []byte) ([]byte, error) {
	return ageinfra.Encrypt(cipher.Recipient, plaintext)
}

func (cipher mysqlBootstrapTestCipher) Open(_ context.Context, ciphertext []byte) ([]byte, error) {
	return ageinfra.Decrypt(cipher.Identity, ciphertext)
}
