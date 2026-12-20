package agent

import (
	"bytes"
	"encoding/base64"
	"testing"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/postgrescandidateaccess"
	ageinfra "github.com/AlanD20/groundplane/internal/infra/age"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

func TestNativeBackingChangePostgresPasswordEnvelopeBoundToExactRequest(t *testing.T) {
	first, err := ageinfra.GenerateKeypair()
	if err != nil {
		t.Fatal(err)
	}
	second, err := ageinfra.GenerateKeypair()
	if err != nil {
		t.Fatal(err)
	}
	request := &agentpb.BackingChangePostgresPasswordRequest{
		Candidate: &agentpb.BackingChangePostgresAccessReviewRequest{
			Scope: &agentpb.BackingChangeLaunchRequest{
				Attempt:        &agentpb.WorkAttemptIdentity{AttemptId: ids.New(ids.KindAttempt)},
				EffectSequence: 1,
				GrantRevision:  10,
				Action:         &agentpb.BackingChangeLaunchRequest_Lookup{Lookup: true},
			},
			CandidateContainerId: string(bytes.Repeat([]byte("d"), 64)), CandidateStartedAtUnixNano: 1,
		},
		Review: &agentpb.WorkInputReference{
			InputId: ids.New(ids.KindPlan),
			Sha256:  bytes.Repeat([]byte{1}, 32),
		},
		CredentialAttachId: ids.New(
			ids.KindAttach,
		), FactsRevision: 7, FactsCiphertextSha256: bytes.Repeat([]byte{2}, 32),
		Recipient: first.Recipient,
	}
	_, _, binding, err := postgrescandidateaccess.PasswordRequestBinding(request)
	if err != nil {
		t.Fatal(err)
	}
	password := []byte(base64.RawURLEncoding.EncodeToString(make([]byte, 32)))
	plaintext := append(append([]byte(nil), binding[:]...), password...)
	defer clear(plaintext)
	encrypted, err := ageinfra.Encrypt(first.Recipient, plaintext)
	if err != nil {
		t.Fatal(err)
	}
	if bytes.Contains(encrypted, password) {
		t.Fatal("wire ciphertext contains plaintext credentials")
	}
	wire := &agentpb.BackingChangePostgresPasswordDelivery{Request: request, Ciphertext: encrypted}
	var borrowed []byte
	err = usePostgresCandidatePasswordEnvelope(t.Context(), request, wire, first, binding, func(value []byte) error {
		if !bytes.Equal(value, password) {
			t.Fatal("selected password changed in transit")
		}
		borrowed = value
		return nil
	})
	if err != nil || len(borrowed) == 0 || !bytes.Equal(borrowed, make([]byte, len(password))) {
		t.Fatalf("valid password was rejected or retained after use: %v", err)
	}
	reject := func([]byte) error {
		t.Fatal("a substituted delivery exposed a credential")
		return nil
	}
	// A replay for a new request can forge the unencrypted echoed selector,
	// but cannot change the scope inside the previously accepted envelope.
	next := proto.CloneOf(request)
	next.FactsRevision++
	_, _, nextBinding, err := postgrescandidateaccess.PasswordRequestBinding(next)
	if err != nil {
		t.Fatal(err)
	}
	wire.Request = next
	if err := usePostgresCandidatePasswordEnvelope(t.Context(), next, wire, first, nextBinding, reject); err == nil {
		t.Fatal("encrypted replay for another credential generation was accepted")
	}
	wire.Request = request
	if err := usePostgresCandidatePasswordEnvelope(t.Context(), request, wire, second, binding, reject); err == nil {
		t.Fatal("encrypted replay was accepted by another ephemeral recipient")
	}
}
